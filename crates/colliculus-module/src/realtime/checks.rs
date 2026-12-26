use super::{permanent, TokenChecks};
use async_trait::async_trait;
use colliculus_core::{
    context::{ContextInputs, RegisteredAgent, CONTEXT_READERS},
    realtime::RealtimeStore,
};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use std::sync::Arc;

/// Like `context.for_agent`, tokens check the caller before directory access.
pub struct DirectoryTokenChecks {
    directory: Arc<dyn ContextInputs>,
    store: RealtimeStore,
    #[cfg(feature = "test-fakes")]
    test_readers: Option<Vec<String>>,
}

impl DirectoryTokenChecks {
    pub fn new(directory: Arc<dyn ContextInputs>, store: RealtimeStore) -> Self {
        Self {
            directory,
            store,
            #[cfg(feature = "test-fakes")]
            test_readers: None,
        }
    }

    #[cfg(feature = "test-fakes")]
    pub fn with_test_readers(mut self, readers: Vec<String>) -> Self {
        self.test_readers = Some(readers);
        self
    }

    fn admits(&self, principal: &str) -> bool {
        #[cfg(feature = "test-fakes")]
        if let Some(readers) = &self.test_readers {
            return readers.iter().any(|reader| reader == principal);
        }
        CONTEXT_READERS.contains(&principal)
    }
}

#[async_trait]
impl TokenChecks for DirectoryTokenChecks {
    async fn authorize(&self, principal: &str, agent: &str) -> Result<RegisteredAgent, Refusal> {
        if !self.admits(principal) {
            return Err(permanent("unknown_agent"));
        }
        let names = self.directory.registered_names().await.map_err(|_| {
            Refusal::new(
                "agent_directory_unavailable".into(),
                "agent directory unavailable".into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
            )
        })?;
        names
            .agents
            .into_iter()
            .find(|entry| entry.agent_id == agent)
            .ok_or_else(|| permanent("unknown_agent"))
    }
    async fn call_available(&self, principal: &str, call: &str) -> Result<(), Refusal> {
        if self.store.retired_call(principal, call)?.is_some()
            || self.store.call_ended_answer(principal, call)?.is_some()
        {
            return Err(permanent("call_id_reuse"));
        }
        Ok(())
    }
}
