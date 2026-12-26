//! Live Interactions API. Routing, vault reads and durable call state belong to the caller.

use std::{fmt, time::Duration};

use async_trait::async_trait;
use cortexkit_role_media::{errors::RefusalClass, realtime::CallReportBody, usage::Measurement};
use reqwest::Client;

use crate::engine::{realtime::VoiceTool, ClassifiedOutcome, EngineCredential, EngineFailure};

mod cancel;
mod wire;

#[cfg(test)]
mod tests;

pub const MODEL: &str = "gemini-live-1";
pub const DUPLEX_MODEL: &str = "gemini-live-duplex-1";

/// Google's live models share one API. What differs between them is decided by
/// matching on this type, so a third model can't be added without deciding it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveModel {
    /// Takes text into a running call and speaks it.
    Live1,
    /// Takes nothing into a running call but tool results, and is billed
    /// mostly by the second.
    Duplex1,
}

impl LiveModel {
    pub const ALL: [Self; 2] = [Self::Live1, Self::Duplex1];

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|model| model.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Live1 => MODEL,
            Self::Duplex1 => DUPLEX_MODEL,
        }
    }

    /// The least that each model accepts. From "low" upwards Google adds
    /// background reasoning, which cost Live 1 three times as much in the same
    /// scripted call (2026-12-24) and chose the tools no better. Duplex always
    /// reasons in the background and refuses "minimal".
    pub(super) const fn thinking_level(self) -> &'static str {
        match self {
            Self::Live1 => "minimal",
            Self::Duplex1 => "low",
        }
    }
}

pub const DEFAULT_VOICE: &str = "Fola";
pub const CALL_VOICES: &[(&str, &str)] = &[
    (DEFAULT_VOICE, DEFAULT_VOICE),
    ("Zephyr", "Zephyr (Bright)"),
    ("Puck", "Puck (Upbeat)"),
    ("Charon", "Charon (Informative)"),
    ("Kore", "Kore (Firm)"),
    ("Fenrir", "Fenrir (Excitable)"),
    ("Leda", "Leda (Youthful)"),
    ("Orus", "Orus (Firm)"),
    ("Aoede", "Aoede (Breezy)"),
    ("Callirrhoe", "Callirrhoe (Easy-going)"),
    ("Autonoe", "Autonoe (Bright)"),
    ("Enceladus", "Enceladus (Breathy)"),
    ("Iapetus", "Iapetus (Clear)"),
    ("Umbriel", "Umbriel (Easy-going)"),
    ("Algieba", "Algieba (Smooth)"),
    ("Despina", "Despina (Smooth)"),
    ("Erinome", "Erinome (Clear)"),
    ("Algenib", "Algenib (Gravelly)"),
    ("Rasalgethi", "Rasalgethi (Informative)"),
    ("Laomedeia", "Laomedeia (Upbeat)"),
    ("Achernar", "Achernar (Soft)"),
    ("Alnilam", "Alnilam (Firm)"),
    ("Schedar", "Schedar (Even)"),
    ("Gacrux", "Gacrux (Mature)"),
    ("Pulcherrima", "Pulcherrima (Forward)"),
    ("Achird", "Achird (Friendly)"),
    ("Zubenelgenubi", "Zubenelgenubi (Casual)"),
    ("Vindemiatrix", "Vindemiatrix (Gentle)"),
    ("Sadachbia", "Sadachbia (Lively)"),
    ("Sadaltager", "Sadaltager (Knowledgeable)"),
    ("Sulafat", "Sulafat (Warm)"),
];

pub mod live_minute {
    //! Estimated quantities for reservations, not provider usage.

    // Three turns per minute can each reread up to 15,000 tokens of starting context.
    pub const INPUT: u64 = 45_000;
    // One minute of input audio at 25 tokens per second.
    pub const INPUT_AUDIO: u64 = 1_500;
    // About 264 image tokens per turn in connected calls, at three turns per minute.
    pub const INPUT_VIDEO: u64 = 800;
    // The model can speak for half the minute at 25 tokens per second.
    pub const OUTPUT_AUDIO: u64 = 750;
    // Budget about 16 output text tokens per turn at three turns per minute.
    pub const OUTPUT: u64 = 50;
    // Budget about 170 thought tokens per turn at three turns per minute, billed as output.
    pub const REASONING: u64 = 500;
}

pub mod duplex_minute {
    //! Estimated quantities for a minute on Duplex, not provider usage. Sound and
    //! picture are billed by the second, so only text and thinking are counted
    //! in tokens.

    // The camera may be on for the whole minute, which adds its rate to the audio rate.
    pub const SECONDS: u64 = 60;
    // Three exchanges per minute can each reread up to 15,000 tokens of starting context.
    // Counted as uncached, because nothing promises that Google serves it from its cache.
    pub const INPUT: u64 = 45_000;
    // Test calls used up to about 60 output text tokens per minute.
    pub const OUTPUT: u64 = 100;
    // Test calls used up to about 150 thought tokens per minute.
    pub const REASONING: u64 = 250;
}

/// A pass or its authenticated WebRTC address. Neither is serializable.
pub struct PhoneSecret(crate::engine::realtime::ClientSecret);

impl PhoneSecret {
    pub fn new(value: String) -> Self {
        Self(crate::engine::realtime::ClientSecret::new(value))
    }

    /// Read only to construct the phone answer or hash the pass into the signed token reference.
    pub fn expose(&self) -> &str {
        self.0.expose()
    }
}

impl fmt::Debug for PhoneSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, formatter)
    }
}

impl fmt::Display for PhoneSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

/// The only secret from a mint the caller can persist, for cleanup after a restart.
#[derive(Debug)]
pub struct RevokeId(PhoneSecret);

impl RevokeId {
    pub fn from_suffix(suffix: &str) -> Option<Self> {
        (suffix.len() == 64 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| Self(PhoneSecret::new(suffix.to_owned())))
    }

    /// Use only for persistence and revocation. Never use as a diagnostic id.
    pub fn expose(&self) -> &str {
        self.0.expose()
    }
}

impl fmt::Display for RevokeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

pub struct CreateRequest<'a> {
    pub model: LiveModel,
    /// The catalog's wire.api prefix, not its full request URL.
    pub base_url: &'a str,
    pub credential: &'a EngineCredential,
    pub voice: &'a str,
    pub system_instruction: &'a str,
    pub silent_seed: &'a str,
    pub tools: &'a [VoiceTool],
}

pub struct InteractionRequest<'a> {
    /// The catalog's wire.api prefix captured when the interaction was created.
    pub base_url: &'a str,
    pub credential: &'a EngineCredential,
    pub interaction_id: &'a str,
}

pub struct PassLifetime {
    pub issued_at_ms: u64,
    pub token_max_ttl_ms: u64,
    pub bound_ms: u64,
}

#[derive(Debug)]
pub struct MintedPass {
    pub pass: PhoneSecret,
    pub connect_url: PhoneSecret,
    pub revoke_id: RevokeId,
    /// The exact deadline for the phone and its token reference.
    pub expires_at_ms: u64,
    /// The deadline on Google's clock, used to retain the revoke duty.
    pub vendor_expires_at_ms: u64,
}

#[derive(Debug)]
pub enum CreateError {
    /// No interaction was created; the request was refused.
    Refused(EngineFailure),
    /// Creation may have happened but no usable interaction id was received.
    Unknown(EngineFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    Cancelled,
    Busy,
}

#[async_trait]
pub trait GeminiLiveEngine: Send + Sync {
    /// Select how the engine's usage events enter the call's usage record.
    fn usage_reader(&self, google: UsageReader) -> UsageReader {
        google
    }

    /// The caller validates routing before reading the credential for create or mint.
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError>;
    async fn mint(
        &self,
        request: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure>;
    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        revoke_id: &RevokeId,
    ) -> Result<(), EngineFailure>;
    /// A single attempt. After `Busy`, and after an error that isn't Google's
    /// refusal ([`is_refusal`]), the caller tries again later.
    async fn cancel(&self, request: InteractionRequest<'_>)
        -> Result<CancelOutcome, EngineFailure>;
}

/// Whether Google clearly refused a request. A timeout, a lost connection, a rate
/// limit or trouble on Google's side is no refusal: the same request may succeed
/// later.
pub fn is_refusal(failure: &EngineFailure) -> bool {
    match failure {
        EngineFailure::Classified { outcome, .. } => matches!(
            outcome,
            ClassifiedOutcome::Refused
                | ClassifiedOutcome::CredentialInvalid
                | ClassifiedOutcome::Billing
        ),
        EngineFailure::NoConnection(_) => false,
        EngineFailure::Passthrough(failure) => failure.class == RefusalClass::Permanent,
    }
}

pub type UsageReader = fn(&[CallReportBody]) -> (Vec<Measurement>, bool);

pub struct GeminiLive {
    client: Client,
    timeout: Duration,
}

impl GeminiLive {
    pub fn new(timeout: Duration) -> Self {
        Self {
            // A create must not be replayed, and a redirect must not forward the key.
            client: crate::tls::http_client()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                // HTTP/2 frame tracing can include the revoke path as a pseudo-header.
                .http1_only()
                .build()
                .expect("HTTP client initialization"),
            timeout,
        }
    }
}
