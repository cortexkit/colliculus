//! One-attempt engine execution and atomic accounting, shared by live and scripted engines.

pub(crate) mod outcome;
mod runner;
mod tracking;

pub use runner::{AttemptRunner, RunnerServices};

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

use async_trait::async_trait;
use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{JobOutput, SubmitRequest},
};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait AttemptService: Send + Sync {
    async fn run(
        &self,
        _principal: &str,
        _job_id: &str,
        _attempt: u32,
        _request: SubmitRequest,
    ) -> Result<JobOutput, Refusal> {
        Err(not_implemented("attempt.run"))
    }
}

#[derive(Default)]
pub struct StubAttempt;
impl AttemptService for StubAttempt {}
