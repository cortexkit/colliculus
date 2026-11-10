//! Attempt accounting and the durable usage feed.

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, usage::*};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait UsageService: Send + Sync {
    async fn read(
        &self,
        _principal: &str,
        _request: UsageReadRequest,
    ) -> Result<UsageReadAnswer, Refusal> {
        Err(not_implemented("usage.read"))
    }
    async fn ack(
        &self,
        _principal: &str,
        _request: UsageAckRequest,
    ) -> Result<UsageAckAnswer, Refusal> {
        Err(not_implemented("usage.ack"))
    }
    async fn attempt_started(
        &self,
        _principal: &str,
        _job: &str,
        _attempt: u32,
        _started_at_ms: u64,
    ) -> Result<(), Refusal> {
        Err(not_implemented("usage.attempt_started"))
    }
    async fn finalize(&self, _record: UsageRecord) -> Result<(), Refusal> {
        Err(not_implemented("usage.finalize"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("usage.startup"))
    }
    /// Abort and join every accounting task before recovery can inspect the same store.
    async fn shutdown(&self) -> Result<(), Refusal> {
        Err(not_implemented("usage.shutdown"))
    }
    /// Insert raw feed bytes for corruption tests without decoding or repairing them.
    async fn seed_usage_entry(&self, _bytes: Vec<u8>) -> Result<(), Refusal> {
        Err(not_implemented("usage.seed_usage_entry"))
    }
}

#[derive(Default)]
pub struct StubUsage;
impl UsageService for StubUsage {}
