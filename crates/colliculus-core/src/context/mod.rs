//! Context pack admission, ranking and stable versioning.

mod builder;
mod front;
mod inputs;
mod service;
mod version;

pub use builder::{ContextBuilder, ContextConfig, FRONT_PACK_MAX_BYTES};
pub use front::{
    Board, BoardItem, BoardLane, FrontParts, FrontRecent, RecentLines, FRONT_RECENT_TOKENS,
    FRONT_SUMMARIES, FRONT_SUMMARY_TOKENS,
};
pub use inputs::{
    ContextInputError, ContextInputs, HeadSession, MagicContext, OwnedRepository, RegisteredAgent,
    RegisteredNames, RegisteredProject, Summary,
};
pub use service::{PackContextService, CONTEXT_READERS, DESKTOP_APP_READER};

#[cfg(test)]
mod tests;

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::{BiasTerm, ContextAnswer, ContextRequest, PackPurpose},
    errors::Refusal,
};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait ContextService: Send + Sync {
    /// Replace test-only agent owners and per-agent readers; production has no owner source.
    async fn configure_principals(
        &self,
        _owners: std::collections::BTreeMap<String, String>,
        _readers: std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<(), Refusal> {
        Err(not_implemented("context.configure_principals"))
    }
    /// Install the test pack served by for_agent for exactly this agent and purpose.
    async fn configure_pack(
        &self,
        _agent_id: &str,
        _purpose: &str,
        _pack: serde_json::Value,
    ) -> Result<(), Refusal> {
        Err(not_implemented("context.configure_pack"))
    }
    /// Abort and join owned context tasks before a replacement instance uses the store.
    async fn shutdown(&self) -> Result<(), Refusal> {
        Err(not_implemented("context.shutdown"))
    }
    async fn for_agent(
        &self,
        _principal: &str,
        _request: ContextRequest,
    ) -> Result<ContextAnswer, Refusal> {
        Err(not_implemented("context.for_agent"))
    }
    /// The spelling hints for work that this module does for an agent, best first:
    /// the terms that `for_agent` gives an app for a voice message to it. They
    /// are private names, and they go to the provider with the recording. The caller has
    /// to check first that the person allows this for the engine it uses.
    async fn spelling_hints(&self, _agent_id: &str) -> Result<Vec<BiasTerm>, Refusal> {
        Err(not_implemented("context.spelling_hints"))
    }
    /// The voice front's pack for one live call. The call's id is what admits
    /// the board read, so a pack asked for without one has no board. `agent` is
    /// the directory entry that the call's request was just checked against; the
    /// directory isn't read again for its name.
    async fn front_for_call(
        &self,
        principal: &str,
        agent: &RegisteredAgent,
        _call_id: &str,
    ) -> Result<ContextAnswer, Refusal> {
        self.for_agent(
            principal,
            ContextRequest::new(agent.agent_id.clone(), PackPurpose::Front),
        )
        .await
    }
}

#[derive(Default)]
pub struct StubContext;
impl ContextService for StubContext {}
