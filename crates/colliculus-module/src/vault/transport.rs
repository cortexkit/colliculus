use super::*;
use crate::peers::{PeerError, PeerTransport, SubcPeerTransport};
use cortexkit_claustrum_client::{
    decode_wire_error, ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolverFuture,
};
use serde_json::{json, Value};
use subc_protocol::{BindIdentity, RouteTarget};

/// The vault's deployed daemon id; scoped grants are served on this management route.
const VAULT_MODULE_ID: &str = "claustrum";

pub(super) fn resolver(
    consumer: Arc<SubcConsumer>,
    options: CallOptions,
) -> Arc<dyn CredentialResolver> {
    let transport = SubcPeerTransport::new(
        consumer,
        vault_target(),
        BindIdentity::new("colliculus", "peers"),
        options,
    );
    Arc::new(ClaustrumCredentialResolver::with_target(
        Arc::new(ScopedTarget(Arc::new(transport))),
        0,
    ))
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
                PeerError::Refused(value) => {
                    decode_wire_error(&serde_json::to_vec(&value).unwrap_or_default())
                }
            })?;
        serde_json::from_slice(&bytes).map_err(|_| invalid_reply())
    }
}

fn invalid_reply() -> CredentialResolverError {
    CredentialResolverError::new(
        CredentialErrorClass::InvalidResponse,
        "credential reply is invalid",
    )
}

impl CredentialGetTarget for ScopedTarget {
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
