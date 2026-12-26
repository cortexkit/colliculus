//! Attempt accounting and the durable usage feed.

use crate::{
    jobs::{ToolJobTask, VendorWork},
    objects::not_implemented,
    store::Migration,
};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, usage::*};
use cortexkit_role_routing::account::AccountForAnswer;

pub(crate) mod feed;
mod service;
pub mod trials;
pub use service::Usage;
pub(crate) use service::{forget_job, insert_record_in_transaction, job_entry_owed, record_ended};
pub(crate) const RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

#[cfg(test)]
mod tests;

pub fn migrations() -> &'static [Migration] {
    service::MIGRATIONS
}

/// The module id of Spending Tracker.
pub const SPENDING_TRACKER: &str = "astrocyte";
pub const INCOMPLETE_JOB_CAPABILITY: &str = "media-usage-incomplete/v1";

#[async_trait]
pub trait UsageReaderPresence: Send + Sync {
    /// Returns `Some(false)` only for confirmed absence; `None` means unknown.
    async fn is_installed(&self, module_id: &str) -> Option<bool>;

    async fn declares(&self, _module_id: &str, _capability: &str) -> bool {
        false
    }
}

#[async_trait]
pub trait UsageService: Send + Sync {
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    async fn fire_timer(&self, _now_ms: u64) -> Result<(), Refusal> {
        Ok(())
    }

    fn feed_witness_stale(&self) -> bool {
        false
    }

    fn bus_wake(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        None
    }
    async fn bus_next(&self) -> Result<Option<UsageEntry>, Refusal> {
        Ok(None)
    }
    async fn bus_advance(&self, _seq: u64) -> Result<(), Refusal> {
        Err(not_implemented("usage.bus_advance"))
    }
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
    /// Commits the attempt start under the call's close lock. The scoped
    /// admission supplies credential attribution but is not written to jobs.
    fn attempt_started_tool(
        &self,
        _task: &ToolJobTask,
        _attempt: u32,
        _started_at_ms: u64,
        _admission: Option<&AccountForAnswer>,
    ) -> Result<(), Refusal> {
        Err(not_implemented("usage.attempt_started_tool"))
    }
    /// Marks a remote attempt just before send. Losing the mark must not block the
    /// send; a failed budget transition still has to be reported to the caller.
    fn mark_attempt_sent(&self, _job: &str, release_budget: bool) -> Result<(), Refusal> {
        if release_budget {
            return Err(not_implemented("usage.mark_attempt_sent"));
        }
        Ok(())
    }
    /// Remember that the provider has accepted this started attempt, so that a later
    /// process can go on with it.
    fn save_vendor_work(&self, _job: &str, _work: &VendorWork) -> Result<(), Refusal> {
        Err(not_implemented("usage.save_vendor_work"))
    }
    /// Forget a started attempt that was refused before anything was sent, so
    /// that it leaves no usage entry, not even after a restart.
    fn discard_attempt(&self, _job: &str) -> Result<(), Refusal> {
        Err(not_implemented("usage.discard_attempt"))
    }
    /// Publish terminal usage, including stream and call records with no job.
    async fn finalize(&self, _record: UsageRecord) -> Result<(), Refusal> {
        Err(not_implemented("usage.finalize"))
    }
    /// Commit the job outcome and immutable usage entry in one store transaction.
    /// A cancellation that already committed keeps its status and clears the record's failure.
    /// An outcome that comes at the job's deadline or later is replaced by `deadline_exceeded`.
    /// Return the immutable committed record, including on a replay, not the proposed outcome.
    async fn finalize_attempt(
        &self,
        _record: UsageRecord,
        _outcome: Result<
            cortexkit_role_media::jobs::JobOutput,
            cortexkit_role_media::errors::Failure,
        >,
    ) -> Result<UsageRecord, Refusal> {
        Err(not_implemented("usage.finalize_attempt"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("usage.startup"))
    }
    /// Every owner has recovered. Whatever had to end because this store was an
    /// older copy, or came from the first public version, has ended.
    async fn recovery_finished(&self) -> Result<(), Refusal> {
        Ok(())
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
pub fn caller_attribution(
    agent_id: Option<String>,
    device: Option<UsageDevice>,
    purpose: Option<UsagePurpose>,
) -> Option<UsageCaller> {
    (agent_id.is_some() || device.is_some() || purpose.is_some()).then(|| {
        let mut caller = UsageCaller::new(agent_id, device);
        caller.purpose = purpose;
        caller
    })
}
