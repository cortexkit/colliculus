use super::{permanent, TokenChecks};
use async_trait::async_trait;
use colliculus_core::{context::ContextInputs, realtime::RealtimeStore};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use std::sync::Arc;

/// Like `context.for_agent`, tokens admit configured readers before directory access.
pub struct DirectoryTokenChecks {
    pub readers: Vec<String>,
    pub directory: Arc<dyn ContextInputs>,
    pub store: RealtimeStore,
}

#[async_trait]
impl TokenChecks for DirectoryTokenChecks {
    async fn authorize(&self, principal: &str, agent: &str) -> Result<(), Refusal> {
        if self.readers.iter().any(|reader| reader == principal) {
            self.members(agent).await
        } else {
            Err(permanent("unknown_agent"))
        }
    }
    async fn call_available(&self, principal: &str, call: &str) -> Result<(), Refusal> {
        if self.store.call(principal, call)?.is_some()
            || self.store.call_ended_answer(principal, call)?.is_some()
        {
            Err(permanent("call_id_reuse"))
        } else {
            Ok(())
        }
    }
    async fn members(&self, agent: &str) -> Result<(), Refusal> {
        let names = self.directory.registered_names().await.map_err(|_| {
            Refusal::new(
                "agent_directory_unavailable".into(),
                "agent directory unavailable".into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
            )
        })?;
        if names.agents.iter().any(|entry| entry.agent_id == agent) {
            Ok(())
        } else {
            Err(permanent("unknown_agent"))
        }
    }
}
