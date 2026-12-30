//! Typed engine boundary. Production attempts remain disabled until orchestration is installed.

use async_trait::async_trait;
use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_role_media::{
    bias::BiasTerm,
    errors::{truncate_failure_message, Failure, Refusal},
    jobs::{JobOutput, SubmitRequest},
    usage::{bounded_vendor_request_id, Measurement},
};
use std::{collections::BTreeMap, time::Duration};

mod cancel;
pub(crate) mod common;
mod credential;
mod descriptor;
#[cfg(test)]
mod descriptor_tests;
pub(crate) mod http;
pub(crate) mod polled;
pub mod realtime;
pub mod stream;
pub(crate) mod visual;
pub use cancel::{CancelError, CancelSlot};
pub use cortexkit_tls::Fault;
pub use credential::{allows_host, may_carry_key, EngineCredential};
pub use descriptor::{
    legacy_descriptor, AuthDescriptor, AuthScheme, InvalidKeyEvidence, InvalidKeyRule,
    KeyDescriptor,
};
pub use polled::VendorJob;
pub use visual::image_dimensions;

#[cfg(feature = "test-fakes")]
pub mod fake;

pub fn migrations() -> &'static [Migration] {
    &[]
}

/// Deliberately has no Debug implementation: credentials are scoped to one attempt.
pub struct EngineRequest {
    pub url: String,
    pub request: SubmitRequest,
    pub media: Vec<u8>,
    pub terms: Vec<BiasTerm>,
    pub credential: Option<EngineCredential>,
    pub decoded_duration_ms: u64,
    /// Lets an attempt go on with the job that an earlier one has started. Without it
    /// every attempt starts a new job.
    pub vendor_job: Option<VendorJob>,
}

impl EngineRequest {
    pub fn with_vendor_job(mut self, job: VendorJob) -> Self {
        self.vendor_job = Some(job);
        self
    }

    pub(crate) fn invalid_key_matches(
        &self,
        status: u16,
        body: &serde_json::Value,
        legacy_match: bool,
    ) -> bool {
        self.credential.as_ref().map_or(legacy_match, |credential| {
            credential.invalid_key.matches(status, body, legacy_match)
        })
    }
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
    /// The provider wasn't reached, and it's known why, such as a proxy that doesn't
    /// answer. Callers get the answer for `Unavailable`. The log and the failure of a
    /// job also name the reason.
    NoConnection(Fault),
    Passthrough(Failure),
}

impl EngineFailure {
    /// The short code for the log if it's known why the provider wasn't reached.
    pub fn fault(&self) -> Option<&'static str> {
        match self {
            Self::NoConnection(fault) => Some(fault.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EngineReport {
    pub outcome: Result<JobOutput, EngineFailure>,
    pub measurements: Option<Vec<Measurement>>,
    pub selectors: BTreeMap<String, String>,
    pub vendor_request_id: Option<String>,
    pub decoded_duration_ms: u64,
}

impl EngineReport {
    /// Truncate passthrough messages here so status and usage can copy the same failure.
    pub fn new(
        mut outcome: Result<JobOutput, EngineFailure>,
        measurements: Option<Vec<Measurement>>,
        vendor_request_id: Option<String>,
        decoded_duration_ms: u64,
    ) -> Self {
        if let Err(EngineFailure::Passthrough(failure)) = &mut outcome {
            failure.message = truncate_failure_message(&failure.message);
        }
        Self {
            outcome,
            measurements,
            selectors: BTreeMap::new(),
            vendor_request_id: vendor_request_id.map(|id| bounded_vendor_request_id(&id)),
            decoded_duration_ms,
        }
    }
}

#[async_trait]
pub trait Engine: Send + Sync {
    /// How long the job's recording plays. The job lane has measured it already, and it
    /// is 0 for a job without a recording.
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }
    /// How long the whole job may take, from sending it to having its result, if this
    /// adapter knows better than the general setting. It never stops by itself.
    fn time_limit(&self, _request: &EngineRequest) -> Option<Duration> {
        None
    }
    /// What a job ends with that took longer than its time limit, if this adapter has
    /// something better to say than that its provider took too long.
    fn timed_out(&self) -> Option<EngineFailure> {
        None
    }
    async fn run(&self, _request: EngineRequest) -> Result<EngineReport, Refusal> {
        Err(not_implemented("engine.run"))
    }
    /// The slot holds a cancel from the moment the provider has accepted the job until
    /// it says that the job is over. So whoever ends the attempt early, or gets a report
    /// without a result, sends the cancel that is still there: the provider would
    /// otherwise finish the work and charge for it. After a result, or after the
    /// provider said that the job is over, the slot is empty.
    ///
    /// It also stays empty where the provider can't stop a job or doesn't document
    /// how: AssemblyAI, Rev AI, Bria, Black Forest Labs, Ideogram and LTX.
    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        _cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        self.run(request).await
    }
}

#[derive(Default)]
pub struct StubEngine;
impl Engine for StubEngine {}

#[cfg(test)]
mod tests;
