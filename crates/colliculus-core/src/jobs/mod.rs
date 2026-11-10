//! Job admission, polling and restart transitions.

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, jobs::*};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait JobService: Send + Sync {
    async fn submit(
        &self,
        _principal: &str,
        _request: SubmitRequest,
    ) -> Result<SubmitAnswer, Refusal> {
        Err(not_implemented("media.submit"))
    }
    async fn status(
        &self,
        _principal: &str,
        _request: StatusRequest,
    ) -> Result<StatusAnswer, Refusal> {
        Err(not_implemented("media.status"))
    }
    async fn result(
        &self,
        _principal: &str,
        _request: ResultRequest,
    ) -> Result<JobOutput, Refusal> {
        Err(not_implemented("media.result"))
    }
    async fn cancel(
        &self,
        _principal: &str,
        _request: CancelRequest,
    ) -> Result<CancelAnswer, Refusal> {
        Err(not_implemented("media.cancel"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("jobs.startup"))
    }
    async fn settle(&self) -> Result<(), Refusal> {
        Err(not_implemented("jobs.settle"))
    }
}

#[derive(Default)]
pub struct StubJobs;
impl JobService for StubJobs {}
