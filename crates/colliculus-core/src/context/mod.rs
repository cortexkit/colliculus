//! Context pack admission, ranking and stable versioning.

mod builder;
mod inputs;
mod service;
mod version;

pub use builder::{ContextBuilder, ContextConfig};
pub use inputs::{
    ContextInputError, ContextInputs, HeadSession, MagicContext, OwnedRepository, RegisteredAgent,
    RegisteredNames, RegisteredProject, Summary,
};
pub use service::PackContextService;

#[cfg(test)]
mod tests;

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::{ContextAnswer, ContextRequest},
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
}

#[derive(Default)]
pub struct StubContext;
impl ContextService for StubContext {}
