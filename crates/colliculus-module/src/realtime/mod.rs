//! Shared capacity and pre-admission checks for live media.

mod audio;
mod calls;
mod checks;
mod lane;
pub(crate) mod notice;
mod observations;
mod streams;
pub(crate) use calls::{claims::TokenInput, reply::VoiceReply};
pub use calls::{CallWatch, Calls, VoiceFrontInputs};
pub use checks::DirectoryTokenChecks;
pub use lane::{Lane, Permit};
pub use streams::{StreamCall, StreamEvents, StreamInputs, Streams};

use std::sync::Arc;

use async_trait::async_trait;
use colliculus_core::{context::RegisteredAgent, realtime::Work};
use cortexkit_role_media::{
    errors::{self, routing_refusal_class, Failure, Refusal, RefusalClass, RefusalDetail},
    realtime::TokenRequest,
};

/// Checks that must complete without routing admission, vendor work or writes.
#[async_trait]
pub trait TokenChecks: Send + Sync {
    /// Admit only the agent's owner or a configured context reader, before any
    /// reads. The agent's directory entry serves the whole request, so a call
    /// reads the directory once.
    async fn authorize(&self, principal: &str, agent_id: &str) -> Result<RegisteredAgent, Refusal>;
    async fn call_available(&self, principal: &str, call_id: &str) -> Result<(), Refusal>;
}

/// Recovers dictation and calls before callers are admitted. They keep their
/// records in one store, which holds up to 30 days of them, so with both
/// assembled the store is read once and each gets its own records, in order.
pub(crate) async fn recover(
    streams: Option<&Streams>,
    calls: Option<&Arc<Calls>>,
) -> Result<(), Refusal> {
    match (streams, calls) {
        (Some(streams), Some(calls)) => {
            let (dictation, live_calls) = streams
                .read_unfinished()?
                .into_iter()
                .partition(|record| matches!(record.work, Work::Stream { .. }));
            streams.resume(dictation).await;
            calls.resume(live_calls).await
        }
        (Some(streams), None) => streams.recover().await,
        (None, Some(calls)) => calls.recover().await,
        (None, None) => Ok(()),
    }
}

/// Until a token runtime supplies its owner directory, fail closed without reading context.
pub struct UnavailableTokenChecks;

#[async_trait]
impl TokenChecks for UnavailableTokenChecks {
    async fn authorize(&self, _: &str, _: &str) -> Result<RegisteredAgent, Refusal> {
        Err(permanent("unknown_agent"))
    }
    async fn call_available(&self, _: &str, _: &str) -> Result<(), Refusal> {
        Err(unsupported())
    }
}

/// Run before decoding stream parameters, looking up a stream or acquiring capacity.
pub fn check_local(
    principal: &str,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
) -> Result<(), Refusal> {
    if principal == "reserved:callosum"
        || scope.is_some_and(|scope| scope.kind == subc_protocol::scope::ScopeKind::Federated)
    {
        return Err(permanent("stream_not_local"));
    }
    Ok(())
}

/// Admit identity, call-id reuse and members before engine or routing work, and
/// answer the called agent's directory entry.
pub async fn check_token(
    checks: &dyn TokenChecks,
    principal: &str,
    request: &TokenRequest,
) -> Result<RegisteredAgent, Refusal> {
    let agent = checks.authorize(principal, &request.agent_id).await?;
    checks.call_available(principal, &request.call_id).await?;
    check_token_members(request)?;
    Ok(agent)
}

/// A purpose the contract doesn't define is refused here, with the invalid
/// members: before any key, admission or cost, and without using up the call id.
fn check_token_members(request: &TokenRequest) -> Result<(), Refusal> {
    for (value, field) in [
        (&request.call_id, "call_id"),
        (&request.agent_id, "agent_id"),
    ] {
        cortexkit_role_media::check_caller_id(value, field).map_err(|_| audio::invalid(field))?;
    }
    // Routing chose this id, not the caller, and may make it longer than theirs.
    if !(1..=256).contains(&request.decision_id.chars().count()) {
        return Err(audio::invalid("decision_id"));
    }
    request.validate().map_err(|error| {
        if error.code == "unsupported" {
            errors::purpose_unsupported()
        } else {
            audio::invalid(error.field.as_deref().unwrap_or("params"))
        }
    })
}

pub(crate) fn unsupported() -> Refusal {
    permanent("unsupported")
}

/// Why a running call or live dictation ends when Model Catalog withdraws its data.
fn withdrawn_failure() -> Failure {
    crate::attempt::outcome::refusal(crate::catalog::unavailable(
        crate::catalog::WITHDRAWN_REASON,
    ))
}

pub(crate) fn permanent(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        code.replace('_', " "),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

/// The media contract lists `admission_lapsed` as transient: the call or dictation
/// is over, but a new one under a new routing decision may succeed.
pub(crate) fn admission_lapsed() -> Refusal {
    Refusal::new(
        "admission_lapsed".into(),
        "admission lapsed".into(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}

/// Why a connected call or a live dictation ends when its permission runs out.
/// `routing_code` is the last reason routing gave for not renewing it, if it gave one.
fn lapse_failure(routing_code: Option<&str>) -> Failure {
    match routing_code {
        Some(code) => Failure::new(
            "routing_refused".into(),
            routing_refusal_class(code),
            "routing did not renew the permission".into(),
        )
        .with_detail([("routing_code".into(), code.into())].into()),
        None => crate::attempt::outcome::refusal(admission_lapsed()),
    }
}

/// Routing's own code in a refusal. A request that routing didn't answer has none.
fn routing_code(refusal: &Refusal) -> Option<String> {
    let code = refusal.detail.members.get("routing_code")?;
    code.as_str().map(str::to_owned)
}

#[cfg(test)]
mod tests;
