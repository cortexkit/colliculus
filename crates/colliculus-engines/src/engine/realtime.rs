//! Phone-call vendor boundary; the caller owns routing, vault reads and persistence.

use std::fmt;

use async_trait::async_trait;
use cortexkit_role_media::{realtime::RealtimePurpose, usage::Measurement};
use zeroize::Zeroizing;

use super::{EngineCredential, EngineFailure};

/// Returned once to the caller, never serialized or copied into a durable engine report.
pub struct ClientSecret(Zeroizing<String>);

impl ClientSecret {
    pub fn new(value: String) -> Self {
        Self(Zeroizing::new(value))
    }

    /// Expose only when assembling the one-time `realtime.token` answer to its caller.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ClientSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

impl<'de> serde::Deserialize<'de> for ClientSecret {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(deserializer).map(Self::new)
    }
}

pub struct MintRequest {
    pub base_url: String,
    pub credential: EngineCredential,
    pub purpose_session: RealtimePurpose,
    /// Vendor lifetime in seconds, from 10 through 60 inclusive.
    pub expires_after_s: u64,
}

#[derive(Debug)]
pub struct Minted {
    pub secret: ClientSecret,
    /// The unattached token's proof stays in memory, never in a store row.
    pub session_id: String,
    /// Vendor Unix timestamp in seconds; the caller also caps expiry at routing's
    /// `account_for` answer's `admission_valid_until_ms`.
    pub expires_at: u64,
}

pub struct AttachRequest {
    /// The base captured at mint, not a fresh catalog lookup.
    pub base_url: String,
    pub credential: EngineCredential,
    pub call_id: String,
    pub expected_session_id: String,
}

pub struct HangupRequest {
    pub base_url: String,
    pub credential: EngineCredential,
    pub call_id: String,
}

#[derive(Debug, Clone, Default)]
pub struct CallReport {
    /// Empty means no vendor figure was received, not zero audio.
    pub measurements: Vec<Measurement>,
    pub pending_item_ids: Vec<String>,
    pub failure: Option<EngineFailure>,
}

#[derive(Debug, Clone)]
pub enum CallUpdate {
    SpeechStarted,
    SpeechStopped,
    TranscriptionActivity,
    ItemOpened(String),
    ItemClosed(String),
    /// Persist this increment once. The report already contains its cumulative total.
    Usage(Vec<Measurement>),
    Finished(Option<EngineFailure>),
}

#[async_trait]
pub trait RealtimeEngine: Send + Sync {
    async fn mint(&self, request: MintRequest) -> Result<Minted, EngineFailure>;
    /// The caller bounds the entire attach by routing's `admission_valid_until_ms`
    /// from the token's `account_for` answer, including credential work before this
    /// call. A mismatch never hangs up the vendor call.
    async fn attach(&self, request: AttachRequest) -> Result<Box<dyn CallSession>, EngineFailure>;
    /// Cleanup needs no live socket or routing permission to continue spending.
    async fn hangup(&self, request: HangupRequest) -> Result<(), EngineFailure>;
}

#[async_trait]
pub trait CallSession: Send {
    /// Cancellation-safe while waiting. Returns Finished once, then None.
    async fn next_update(&mut self) -> Option<CallUpdate>;
    fn report(&self) -> CallReport;
    /// Makes one bounded HTTP attempt; every HTTP status has the same outcome.
    async fn hangup(&mut self) -> Result<(), EngineFailure>;
}
