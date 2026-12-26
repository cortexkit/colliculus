use super::Event;
use colliculus_core::context::HeadSession;
use cortexkit_role_llm_runner::{session_ref, SessionIdentity};

#[derive(Debug, PartialEq)]
pub enum Wake {
    Catalog,
    /// Model Catalog's trust file changed. The event's state and id are not
    /// acted on; the file is read again.
    CatalogTrust,
    /// The agent whose board changed, and the board's change counter.
    Board {
        agent: String,
        seq: u64,
    },
    Memory,
    Turn(String),
    /// A model of the Local AI Engine was installed or removed, or its speed is known
    /// now. The event isn't acted on; the engine is asked.
    LocalModels,
}

impl Wake {
    pub fn decode(event: &Event) -> Result<Self, &'static str> {
        if event.version != 1 {
            return Err("unknown_version");
        }
        match (event.module.as_str(), event.event.as_str()) {
            ("fusiform", "catalog_changed") => {
                let body: serde_json::Value =
                    serde_json::from_slice(&event.body).map_err(|_| "catalog_payload")?;
                body["catalog_version"].as_u64().ok_or("catalog_version")?;
                Ok(Self::Catalog)
            }
            ("fusiform", "catalog_trust") => {
                serde_json::from_slice::<fusiform_protocol::CatalogTrustEvent>(&event.body)
                    .map_err(|_| "catalog_trust_payload")?;
                Ok(Self::CatalogTrust)
            }
            // Update readers before publishers rename prefrontal-core to prefrontal.
            // Keep both names until every publisher has switched, then drop the old one.
            ("prefrontal-core" | "prefrontal", "board_changed") => {
                let body: serde_json::Value =
                    serde_json::from_slice(&event.body).map_err(|_| "board_payload")?;
                let seq = body["seq"].as_u64().ok_or("board_seq")?;
                let agent = body["agent_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("board_agent")?;
                Ok(Self::Board {
                    agent: agent.into(),
                    seq,
                })
            }
            ("magic-context", "memory_changed") => {
                event
                    .headers
                    .get("revision")
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or("memory_revision")?;
                match event.headers.get("level").map(String::as_str) {
                    Some("global") => {}
                    Some("project" | "workspace")
                        if event.headers.get("owner_id").is_some_and(|s| !s.is_empty()) => {}
                    _ => return Err("memory_owner"),
                }
                // Call heads do not retain project/workspace ownership. A wake
                // safely re-reads all live calls rather than missing an owner.
                Ok(Self::Memory)
            }
            ("thalamus-harness", "turn_ended") | ("broca", "run.ended") => {
                let reference = event
                    .headers
                    .get("session_ref")
                    .filter(|s| !s.is_empty())
                    .ok_or("session_ref")?;
                Ok(Self::Turn(reference.clone()))
            }
            // Versions of the engine without the first event still tell about downloads.
            ("synapse", "models_changed" | "download_state") => Ok(Self::LocalModels),
            _ => Err("unknown_subject"),
        }
    }

    pub fn matches(&self, agent: &str, head: &HeadSession) -> bool {
        match self {
            Self::Catalog | Self::CatalogTrust | Self::LocalModels => false,
            Self::Board { agent: changed, .. } => changed == agent,
            Self::Memory => true,
            Self::Turn(reference) => {
                reference
                    == &session_ref(&SessionIdentity {
                        runner: &head.runner_module,
                        harness: &head.harness,
                        session: &head.session,
                    })
            }
        }
    }
}
