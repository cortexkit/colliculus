//! Context pack admission, ranking and stable versioning.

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
