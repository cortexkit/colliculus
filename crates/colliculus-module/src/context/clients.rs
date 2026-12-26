use crate::peers::{ContextInputs, PeerError, PeerTransport, SubcPeerTransport};
use crate::service::routing_transport::{CapabilityTransport, HEAD_CAPABILITY};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_client_rs::consumer::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

// Entorhinal owns the live agent and project directories, not head-session location.
const DIRECTORY_MODULE_ID: &str = "entorhinal";
// Find the owner of agents' active runner sessions even if its module is renamed.
// Magic Context exposes its admitted cross-module reads on this internal service.
const MAGIC_CONTEXT_MODULE_ID: &str = "magic-context";
const MAGIC_CONTEXT_SERVICE_ID: &str = "mc-context-read";

/// Peer routes sharing startup's authenticated consumer connection, without
/// attaching an agent or session scope to the route.
pub struct SubcContextInputs {
    consumer: Arc<SubcConsumer>,
    directory: Arc<dyn PeerTransport>,
    heads: Arc<dyn PeerTransport>,
    magic: Arc<dyn PeerTransport>,
    head_timeout: Duration,
}

impl SubcContextInputs {
    /// `options` must come from `service::lifecycle::launch_call_options()`.
    /// The Magic Context route declares that it speaks `mc-context-read/v1`;
    /// launch identity and transport policy are preserved on all three routes.
    /// `head_timeout` bounds only the head calls (lookup, lease end, board read),
    /// which sit on a live call's path; the other routes keep `options`.
    pub fn new(consumer: Arc<SubcConsumer>, options: CallOptions, head_timeout: Duration) -> Self {
        let transport = |target, options| -> Arc<dyn PeerTransport> {
            Arc::new(SubcPeerTransport::new(
                consumer.clone(),
                target,
                BindIdentity::new("colliculus", "context"),
                options,
            ))
        };
        let heads = Arc::new(CapabilityTransport::with_consumer(
            consumer.clone(),
            HEAD_CAPABILITY,
            BindIdentity::new("colliculus", "context"),
            options.clone(),
        ));
        let [(directory, directory_options), (magic, magic_options)] = routes(options);
        let directory = transport(directory, directory_options);
        let magic = transport(magic, magic_options);
        Self {
            consumer,
            directory,
            heads,
            magic,
            head_timeout,
        }
    }
}

fn routes(options: CallOptions) -> [(RouteTarget, CallOptions); 2] {
    let mut magic_options = options.clone();
    magic_options
        .role_versions
        .get_or_insert_with(Default::default)
        .insert(MAGIC_CONTEXT_SERVICE_ID.into(), "v1".into());
    [
        (
            RouteTarget::ManagementSurface {
                module_id: DIRECTORY_MODULE_ID.into(),
            },
            options,
        ),
        (
            RouteTarget::InternalService {
                module_id: MAGIC_CONTEXT_MODULE_ID.into(),
                service_id: MAGIC_CONTEXT_SERVICE_ID.into(),
            },
            magic_options,
        ),
    ]
}

async fn read(
    transport: &dyn PeerTransport,
    method: &str,
    params: Value,
) -> Result<Value, PeerError> {
    let bytes = transport.call(method, params).await?;
    serde_json::from_slice(&bytes).map_err(|_| PeerError::InvalidReply)
}

async fn head_read(
    transport: &dyn PeerTransport,
    timeout: Duration,
    method: &str,
    params: Value,
) -> Result<Value, PeerError> {
    tokio::time::timeout(timeout, read(transport, method, params))
        .await
        .map_err(|_| PeerError::Unavailable)?
}

#[async_trait]
impl ContextInputs for SubcContextInputs {
    async fn fleet_identity(&self, params: Value) -> Result<Value, PeerError> {
        read(self.directory.as_ref(), "agent.fleet_identity", params).await
    }
    async fn enumerate(&self, params: Value) -> Result<Value, PeerError> {
        read(self.directory.as_ref(), "enumerate", params).await
    }
    async fn runner_head_locate(&self, params: Value) -> Result<Value, PeerError> {
        head_read(
            self.heads.as_ref(),
            self.head_timeout,
            "runner_head.locate",
            params,
        )
        .await
    }
    async fn head_reader_end(&self, params: Value) -> Result<Value, PeerError> {
        head_read(
            self.heads.as_ref(),
            self.head_timeout,
            "head_reader.end",
            params,
        )
        .await
    }
    async fn memories(&self, params: Value) -> Result<Value, PeerError> {
        read(self.magic.as_ref(), "context.memories", params).await
    }
    async fn summaries(&self, params: Value) -> Result<Value, PeerError> {
        read(self.magic.as_ref(), "context.summaries", params).await
    }
    async fn recent(&self, params: Value) -> Result<Value, PeerError> {
        read(self.magic.as_ref(), "context.recent", params).await
    }
    async fn head_reader_board(&self, params: Value) -> Result<Value, PeerError> {
        // A board read sits on a live call's path like the head lookup.
        head_read(
            self.heads.as_ref(),
            self.head_timeout,
            "head_reader.board",
            params,
        )
        .await
    }
    async fn catalog_list(&self) -> Result<Value, PeerError> {
        let catalog = self
            .consumer
            .catalog_snapshot(None)
            .await
            .map_err(|_| PeerError::Unavailable)?;
        Ok(
            json!({"catalog_complete": catalog.catalog_complete, "modules": catalog.modules.into_iter().map(|module| json!({
            "module_id": module.module_id, "nonce_verified": module.nonce_verified,
            "provides": module.capabilities.map(|facts| facts.provides).unwrap_or_default(),
        })).collect::<Vec<_>>() }),
        )
    }
}

#[async_trait]
impl crate::peers::UsageCatalogInputs for SubcContextInputs {
    async fn supervisor_list(&self) -> Result<Value, PeerError> {
        let supervisor = self
            .consumer
            .supervisor_list()
            .await
            .map_err(|_| PeerError::Unavailable)?;
        Ok(
            json!({"modules": supervisor.modules.into_iter().map(|module| json!({
            "module_id": module.module_id,
        })).collect::<Vec<_>>() }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, time::Duration};

    #[cfg(feature = "test-fakes")]
    #[tokio::test]
    async fn pinned_v3_module_ends_decode_current_expired_and_replaced_calls() {
        use crate::peers::fake::{RunnerFake, RunnerReply};
        use sha2::{Digest, Sha256};
        // head_reader.end request/reply samples from prefrontal-core's repository,
        // frozen at d34ce024748f75f4d0a986659964b0f03e07a9e7.
        let root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/head-reader-v3");
        let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        for line in sums.lines() {
            let (expected, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(root.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{name}");
        }
        for (name, current) in [
            ("call-module-end-current.json", true),
            ("call-module-end-expired.json", false),
            ("call-module-end-replaced.json", false),
        ] {
            let sample: Value =
                serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap();
            let transport = RunnerFake::new();
            transport.script(
                "head_reader.end",
                vec![RunnerReply::Raw(
                    serde_json::to_vec(&sample["reply"]).unwrap(),
                )],
            );
            let reply = head_read(
                &transport,
                Duration::from_secs(1),
                "head_reader.end",
                sample["request"]["params"].clone(),
            )
            .await
            .unwrap();
            assert_eq!(reply, sample["reply"]);
            if current {
                assert_eq!(reply["result"]["ended"], 1);
            } else {
                assert_eq!(reply["result"]["outcome"], "not_current_call");
            }
            assert!(transport.calls()[0].params["call_id"].is_string());
        }
    }

    #[cfg(feature = "test-fakes")]
    #[tokio::test(start_paused = true)]
    async fn core_management_calls_are_bounded_and_end_names_call_identity() {
        use crate::peers::fake::{RunnerFake, RunnerReply};
        let transport = RunnerFake::new();
        let params = json!({"agent_id":"invented-agent", "purpose":"voice_front", "call_id":"invented-call"});
        transport.script(
            "head_reader.end",
            vec![RunnerReply::Raw(
                serde_json::to_vec(&json!({"ended":true})).unwrap(),
            )],
        );
        assert_eq!(
            head_read(
                &transport,
                Duration::from_secs(2),
                "head_reader.end",
                params.clone()
            )
            .await
            .unwrap(),
            json!({"ended":true})
        );
        assert_eq!(transport.calls()[0].method, "head_reader.end");
        assert_eq!(transport.calls()[0].params, params);
        for method in ["head_reader.end", "runner_head.locate", "head_reader.board"] {
            transport.script(
                method,
                vec![RunnerReply::Delayed(
                    Duration::from_secs(10),
                    Box::new(RunnerReply::Unavailable),
                )],
            );
            assert!(matches!(
                head_read(&transport, Duration::from_secs(2), method, json!({})).await,
                Err(PeerError::Unavailable)
            ));
        }
    }

    #[test]
    fn context_routes_use_the_deployed_modules_and_explicit_magic_context_role_version() {
        let options = CallOptions {
            timeout: Duration::from_secs(9),
            role_versions: Some(BTreeMap::from([("other-role".into(), "v2".into())])),
            ..CallOptions::default()
        };
        let [(directory, directory_options), (magic, magic_options)] = routes(options);
        assert_eq!(
            directory,
            RouteTarget::ManagementSurface {
                module_id: "entorhinal".into()
            }
        );
        assert_eq!(
            magic,
            RouteTarget::InternalService {
                module_id: "magic-context".into(),
                service_id: "mc-context-read".into(),
            }
        );
        assert_eq!(
            directory_options.role_versions,
            Some(BTreeMap::from([("other-role".into(), "v2".into())]))
        );
        assert_eq!(
            magic_options.role_versions.as_ref().unwrap(),
            &BTreeMap::from([
                ("other-role".into(), "v2".into()),
                ("mc-context-read".into(), "v1".into()),
            ])
        );
        for options in [directory_options, magic_options] {
            assert_eq!(options.timeout, Duration::from_secs(9));
            assert!(options.consumer_identity.is_none());
        }
    }
}
