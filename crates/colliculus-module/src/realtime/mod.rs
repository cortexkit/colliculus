//! Shared capacity and pre-admission checks for live media.

mod audio;
mod calls;
mod checks;
mod lane;
mod streams;
pub use calls::{CallWatch, Calls, VoiceFrontInputs};
pub use checks::DirectoryTokenChecks;
pub use lane::{Lane, Permit};
pub use streams::{StreamCall, StreamInputs, Streams};

use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    realtime::{RealtimePurpose, TokenRequest},
};

/// Checks that must complete without routing admission, vendor work or writes.
#[async_trait]
pub trait TokenChecks: Send + Sync {
    /// Admit only the agent's owner or a configured context reader, before any reads.
    async fn authorize(&self, principal: &str, agent_id: &str) -> Result<(), Refusal>;
    async fn call_available(&self, principal: &str, call_id: &str) -> Result<(), Refusal>;
    async fn members(&self, agent_id: &str) -> Result<(), Refusal>;
}

/// Until a token runtime supplies its owner directory, fail closed without reading context.
pub struct UnavailableTokenChecks;

#[async_trait]
impl TokenChecks for UnavailableTokenChecks {
    async fn authorize(&self, _: &str, _: &str) -> Result<(), Refusal> {
        Err(permanent("unknown_agent"))
    }
    async fn call_available(&self, _: &str, _: &str) -> Result<(), Refusal> {
        Err(unsupported())
    }
    async fn members(&self, _: &str) -> Result<(), Refusal> {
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

/// Keep voice-front refusal after identity, reuse and membership, but before admission.
pub async fn check_token(
    checks: &dyn TokenChecks,
    principal: &str,
    request: &TokenRequest,
) -> Result<(), Refusal> {
    check_token_staged(checks, principal, request, false).await
}

pub(crate) async fn check_token_staged(
    checks: &dyn TokenChecks,
    principal: &str,
    request: &TokenRequest,
    voice_front: bool,
) -> Result<(), Refusal> {
    checks.authorize(principal, &request.agent_id).await?;
    checks.call_available(principal, &request.call_id).await?;
    for (value, field) in [
        (&request.call_id, "call_id"),
        (&request.agent_id, "agent_id"),
        (&request.decision_id, "decision_id"),
    ] {
        cortexkit_role_media::check_caller_id(value, field).map_err(|_| audio::invalid(field))?;
    }
    checks.members(&request.agent_id).await?;
    if request.purpose == RealtimePurpose::VoiceFront && !voice_front {
        let mut refusal = permanent("front_unavailable");
        refusal
            .detail
            .members
            .insert("reason".into(), "front_not_served".into());
        return Err(refusal);
    }
    Ok(())
}

pub(crate) fn unsupported() -> Refusal {
    permanent("unsupported")
}

pub(crate) fn permanent(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        code.replace('_', " "),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

#[cfg(test)]
mod tests;
