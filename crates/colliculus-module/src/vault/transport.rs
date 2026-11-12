use super::*;
use crate::peers::{PeerError, PeerTransport, SubcPeerTransport};
use colliculus_engines::engine::{AuthDescriptor, AuthScheme, InvalidKeyEvidence, KeyDescriptor};
use cortexkit_claustrum_client::{
    decode_wire_error, AuthScheme as ClientAuthScheme, ClaustrumCredentialResolver,
    CredentialGetTarget, CredentialResolver, CredentialResolverFuture, ListedCredential,
    WatchNotice,
};
use futures_util::{Stream, StreamExt};
use serde_json::{json, Value};
use subc_client_rs::consumer::SubscribeOptions;
use subc_protocol::{BindIdentity, RouteTarget};

/// The vault's deployed daemon id; scoped grants are served on this management route.
const VAULT_MODULE_ID: &str = "claustrum";

pub(super) fn source(consumer: Arc<SubcConsumer>, options: CallOptions) -> Arc<dyn KeySource> {
    let transport = SubcPeerTransport::new(
        consumer.clone(),
        vault_target(),
        BindIdentity::new("colliculus", "peers"),
        options.clone(),
    );
    let resolver = Arc::new(ClaustrumCredentialResolver::with_target(
        Arc::new(ScopedTarget(Arc::new(transport))),
        0,
    ));
    Arc::new(ClientSource {
        resolver,
        watch: Some((consumer, options)),
    })
}

struct ClientSource {
    resolver: Arc<dyn CredentialResolver>,
    watch: Option<(Arc<SubcConsumer>, CallOptions)>,
}

#[async_trait]
impl KeySource for ClientSource {
    async fn get_scoped(
        &self,
        credential_id: &str,
    ) -> Result<ScopedCredential, CredentialResolverError> {
        let mut credential = self.resolver.get_scoped(credential_id).await?;
        // Older vaults omit these fields; the default descriptor keeps such keys on
        // the compiled per-provider settings.
        let descriptor = KeyDescriptor {
            auth: credential.auth.take().map(|auth| AuthDescriptor {
                header: auth.header,
                scheme: match auth.scheme {
                    ClientAuthScheme::Bearer => AuthScheme::Bearer,
                    ClientAuthScheme::Raw => AuthScheme::Raw,
                },
            }),
            hosts: credential.hosts.take(),
            invalid_key: credential
                .invalid_key
                .take()
                .map(|evidence| InvalidKeyEvidence {
                    status: evidence.status,
                    error_code: evidence.error_code,
                    error_code_field: evidence.error_code_field,
                }),
        };
        Ok(ScopedCredential {
            credential,
            descriptor,
        })
    }

    async fn list(&self) -> Result<Vec<ListedKey>, CredentialResolverError> {
        let listing = self.resolver.list_scoped().await?;
        Ok(listing
            .credentials
            .into_iter()
            .flat_map(map_listed)
            .collect())
    }

    async fn watch(&self) -> Result<KeyChanges, CredentialResolverError> {
        let (consumer, options) = self
            .watch
            .as_ref()
            .ok_or_else(CredentialResolverError::unavailable)?;
        let subscription = consumer
            .subscribe(
                vault_target(),
                BindIdentity::new("colliculus", "peers"),
                watch_request(),
                watch_options(options),
            )
            .await
            .map_err(|_| CredentialResolverError::transport("credential watch unavailable"))?;
        Ok(decode_changes(futures_util::stream::unfold(
            subscription,
            |mut subscription| async move {
                let bytes = subscription.events().recv().await?;
                Some((bytes, subscription))
            },
        )))
    }

    async fn report_auth_failure(
        &self,
        credential_id: &str,
        record_version: u64,
        status: u16,
    ) -> Result<bool, CredentialResolverError> {
        self.resolver
            .report_auth_failure(credential_id, record_version, status)
            .await
    }
}

fn watch_request() -> Vec<u8> {
    serde_json::to_vec(&json!({"method": "auth.watch_scoped", "params": {}}))
        .expect("static watch request")
}

fn watch_options(options: &CallOptions) -> SubscribeOptions {
    SubscribeOptions {
        priority: options.priority,
        admission_class: options.admission_class,
        route_retry: options.route_retry,
        route_retry_deadline: options.route_retry_deadline,
        route_open_timeout: options.timeout,
        consumer_identity: options.consumer_identity.clone(),
        reverse_requests: options.reverse_requests.clone(),
        role_versions: options.role_versions.clone(),
        ..SubscribeOptions::default()
    }
}

fn decode_changes(events: impl Stream<Item = Vec<u8>> + Send + 'static) -> KeyChanges {
    // Invalid notices close the stream: reconnecting must re-read the inventory.
    Box::pin(
        events
            .take_while(|bytes| std::future::ready(WatchNotice::decode(bytes).is_ok()))
            .map(|_| ()),
    )
}

fn map_listed(row: ListedCredential) -> Vec<ListedKey> {
    if !row
        .categories
        .iter()
        .any(|category| category == "media-provider")
    {
        return Vec::new();
    }
    // The vault's Fusiform provider id is the same id engine rows use, so it maps
    // any provider. Without it (older vaults), only the two providers with
    // compiled settings are mapped from the stored routing ids. `serves` names
    // model vendors, not mapped provider identities or reachability.
    let mut providers: Vec<_> = match &row.fusiform_provider_id {
        Some(id) => vec![id.as_str()],
        None => row
            .provider_ids
            .iter()
            .filter_map(|id| match id.as_str() {
                "openai" => Some("openai"),
                "google" => Some("google"),
                _ => None,
            })
            .collect(),
    };
    providers.sort_unstable();
    providers.dedup();
    let providers = if providers.is_empty() {
        vec![None]
    } else {
        providers.into_iter().map(Some).collect()
    };
    providers
        .into_iter()
        .map(|provider| ListedKey {
            credential_id: row.id.clone(),
            provider: provider.map(str::to_owned),
            usable: row.state == "active",
            hosts: row.hosts.clone(),
        })
        .collect()
}

fn vault_target() -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: VAULT_MODULE_ID.into(),
    }
}

struct ScopedTarget(Arc<dyn PeerTransport>);

impl ScopedTarget {
    async fn request(&self, method: &str, params: Value) -> Result<Value, CredentialResolverError> {
        let bytes = self
            .0
            .call(method, params)
            .await
            .map_err(|error| match error {
                PeerError::Unavailable => {
                    CredentialResolverError::transport("credential transport unavailable")
                }
                PeerError::InvalidReply => invalid_reply(),
                PeerError::Refused(value) => module_refusal(value),
            })?;
        serde_json::from_slice(&bytes).map_err(|_| invalid_reply())
    }
}

fn module_refusal(value: Value) -> CredentialResolverError {
    // Keep structured credential refusals permanent when operator repair is needed;
    // treating them as unknown route failures would invite futile retries.
    let class = match value.get("code").and_then(Value::as_str) {
        Some("not_found") => Some(CredentialErrorClass::CredentialAbsent),
        Some("auth_required") => Some(CredentialErrorClass::AuthRequired),
        _ => match value
            .pointer("/detail/class")
            .or_else(|| value.get("class"))
            .and_then(Value::as_str)
        {
            Some("auth_required") => Some(CredentialErrorClass::AuthRequired),
            Some("credential_absent") => Some(CredentialErrorClass::CredentialAbsent),
            Some("unauthorized") => Some(CredentialErrorClass::Unauthorized),
            Some("permanent") => Some(CredentialErrorClass::Permanent),
            Some("transient") => Some(CredentialErrorClass::Transient),
            Some("context_overflow") => Some(CredentialErrorClass::ContextOverflow),
            _ => None,
        },
    };
    if let Some(class) = class {
        CredentialResolverError::new(class, "credential request refused")
    } else {
        decode_wire_error(&serde_json::to_vec(&value).unwrap_or_default())
    }
}

fn invalid_reply() -> CredentialResolverError {
    CredentialResolverError::new(
        CredentialErrorClass::InvalidResponse,
        "credential reply is invalid",
    )
}

impl CredentialGetTarget for ScopedTarget {
    fn credential_list_scoped(
        &self,
    ) -> CredentialResolverFuture<'_, Result<Value, CredentialResolverError>> {
        Box::pin(async { self.request("credential.list_scoped", json!({})).await })
    }
    fn credential_get<'a>(
        &'a self,
        _raw_handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async {
            Err(CredentialResolverError::new(
                CredentialErrorClass::Permanent,
                "unscoped credential reads are disabled",
            ))
        })
    }

    fn credential_get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.request(
                "credential.get_scoped",
                json!({ "credential_id": credential_id }),
            )
            .await
        })
    }

    fn credential_report_auth_failure<'a>(
        &'a self,
        credential_id: &'a str,
        record_version: u64,
        provider_status: u16,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.request(
                "credential.report_auth_failure",
                json!({
                    "credential_id": credential_id,
                    "record_version": record_version,
                    "provider_status": provider_status,
                }),
            )
            .await
        })
    }
}

#[cfg(test)]
mod tests;
