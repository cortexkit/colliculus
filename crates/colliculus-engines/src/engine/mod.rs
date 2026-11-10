//! Typed engine boundary. Production attempts remain disabled until orchestration is installed.

use async_trait::async_trait;
use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_role_media::{
    bias::BiasTerm,
    errors::{Failure, Refusal},
    jobs::{JobOutput, SubmitRequest},
    usage::Measurement,
};

pub fn migrations() -> &'static [Migration] {
    &[]
}

/// Deliberately has no Debug implementation: credentials are scoped to one attempt.
pub struct EngineRequest {
    pub request: SubmitRequest,
    pub media: Vec<u8>,
    pub terms: Vec<BiasTerm>,
    pub credential: Option<String>,
    pub decoded_duration_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClassifiedOutcome {
    CredentialInvalid,
    Billing,
    RateLimited,
    Refused,
    Unavailable,
    MalformedReply,
    EmptyResult,
}

#[derive(Debug, Clone)]
pub enum EngineFailure {
    Classified {
        outcome: ClassifiedOutcome,
        message: String,
        provider_code: Option<String>,
        retry_after_ms: Option<u64>,
    },
    Passthrough(Failure),
}

#[derive(Debug, Clone)]
pub struct EngineReport {
    pub outcome: Result<JobOutput, EngineFailure>,
    pub measurements: Option<Vec<Measurement>>,
    pub vendor_request_id: Option<String>,
    pub decoded_duration_ms: u64,
}

#[async_trait]
pub trait Engine: Send + Sync {
    async fn decoded_duration_ms(&self, _request: &EngineRequest) -> Result<u64, Refusal> {
        Err(not_implemented("engine.decode"))
    }
    async fn run(&self, _request: EngineRequest) -> Result<EngineReport, Refusal> {
        Err(not_implemented("engine.run"))
    }
}

#[derive(Default)]
pub struct StubEngine;
impl Engine for StubEngine {}
