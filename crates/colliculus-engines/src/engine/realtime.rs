//! Phone-call vendor boundary; the caller owns routing, vault reads and persistence.
//!
//! `SessionConfig` selects the mint body; attach also carries the purpose because
//! dictation keeps its original event/error/usage rules. Voice-front updates expose
//! function calls without dispatching them. Consumers deduplicate by vendor call id.
//! Token usage is raw, optional vendor data, not measurements: missing detail objects
//! never imply text-only totals. Usage-record policy belongs to the caller.
//!
//! Take `CallSession::sender` before receiving updates. Its bounded writes use an
//! independent socket half, so a caller can select updates/end requests while a
//! write is pending. Each send allocates its own event id. Dropping the session
//! cancels writes; the caller must also cancel its write future when closing starts.

use std::{fmt, sync::Arc};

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

pub enum SessionConfig {
    Dictation,
    VoiceFront(VoiceSessionConfig),
}

pub struct VoiceSessionConfig {
    pub model: String,
    pub transcription_model: String,
    pub voice: String,
    pub instructions: String,
    pub tools: Vec<VoiceTool>,
}

pub struct VoiceTool {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}

pub struct MintRequest {
    pub base_url: String,
    pub credential: EngineCredential,
    pub session: SessionConfig,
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
    pub purpose: RealtimePurpose,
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

#[derive(Clone)]
pub enum CallUpdate {
    SpeechStarted,
    SpeechStopped,
    TranscriptionActivity,
    ItemOpened(String),
    ItemClosed(String),
    /// Persist this increment once. The report already contains its cumulative total.
    Usage(Vec<Measurement>),
    TranscriptionUsage(Vec<Measurement>),
    FunctionCall(FunctionCall),
    InputTranscript {
        item_id: String,
        text: String,
    },
    InputTranscriptionFailed {
        item_id: String,
    },
    FrontTranscript {
        item_id: String,
        text: String,
    },
    FrontSpeechStarted {
        response_id: String,
    },
    FrontSpeechStopped {
        response_id: String,
    },
    ResponseCreated {
        response_id: String,
    },
    FinalSpeechCreated {
        response_id: String,
    },
    ResponseDone {
        response_id: String,
        usage: Option<Box<TokenUsage>>,
    },
    SessionUpdated {
        /// Effective instructions echoed by the vendor, for exact confirmation.
        instructions: String,
    },
    VendorError(VendorError),
    Finished(Option<EngineFailure>),
}

// Updates can carry spoken words, tool arguments and persona text. Debug output
// names only the variant, including when a consumer logs an unexpected update.
impl fmt::Debug for CallUpdate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::SpeechStarted => "SpeechStarted",
            Self::SpeechStopped => "SpeechStopped",
            Self::TranscriptionActivity => "TranscriptionActivity",
            Self::ItemOpened(_) => "ItemOpened",
            Self::ItemClosed(_) => "ItemClosed",
            Self::Usage(_) => "Usage",
            Self::TranscriptionUsage(_) => "TranscriptionUsage",
            Self::FunctionCall(_) => "FunctionCall",
            Self::InputTranscript { .. } => "InputTranscript",
            Self::InputTranscriptionFailed { .. } => "InputTranscriptionFailed",
            Self::FrontTranscript { .. } => "FrontTranscript",
            Self::FrontSpeechStarted { .. } => "FrontSpeechStarted",
            Self::FrontSpeechStopped { .. } => "FrontSpeechStopped",
            Self::ResponseCreated { .. } => "ResponseCreated",
            Self::FinalSpeechCreated { .. } => "FinalSpeechCreated",
            Self::ResponseDone { .. } => "ResponseDone",
            Self::SessionUpdated { .. } => "SessionUpdated",
            Self::VendorError(_) => "VendorError",
            Self::Finished(_) => "Finished",
        };
        formatter.write_str(name)
    }
}

#[derive(Clone)]
pub struct FunctionCall {
    pub response_id: String,
    pub call_id: String,
    pub name: String,
    /// Untrusted JSON text; malformed arguments are answered by the runtime.
    pub arguments: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenDetails {
    pub text_tokens: Option<String>,
    pub audio_tokens: Option<String>,
    pub image_tokens: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputTokenDetails {
    pub tokens: TokenDetails,
    pub cached_tokens: Option<String>,
    pub cached_tokens_details: Option<TokenDetails>,
}

/// Exact vendor quantities, without assigning totals to any billing role.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TokenUsage {
    pub total_tokens: Option<String>,
    pub input_tokens: Option<String>,
    pub output_tokens: Option<String>,
    pub input_token_details: Option<InputTokenDetails>,
    pub output_token_details: Option<TokenDetails>,
    /// Totals cannot distinguish audio/text/cache when a detail object is absent.
    pub totals_without_details: bool,
}

#[derive(Clone)]
pub struct VendorError {
    pub event_id: Option<String>,
    pub error_type: Option<String>,
    pub code: Option<String>,
}

pub enum ClientEvent {
    FunctionOutput {
        call_id: String,
        output: String,
    },
    ResponseCreate,
    /// Speak outside the conversation, without calling any of its tools.
    FinalSpeech {
        text: String,
    },
    SessionUpdate {
        instructions: String,
    },
    /// A system-role message appended to the conversation. Unlike new
    /// instructions, it leaves the model's cached prefix intact.
    SystemMessage {
        text: String,
    },
}

#[async_trait]
pub trait CallSender: Send + Sync {
    /// One bounded write, returning its unique client event id on success.
    /// A failed/cancelled write is terminal; it is never retried by the engine.
    async fn send(&self, event: ClientEvent) -> Result<String, EngineFailure>;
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
    fn sender(&self) -> Arc<dyn CallSender>;
    /// Cancellation-safe while waiting. Returns Finished once, then None.
    async fn next_update(&mut self) -> Option<CallUpdate>;
    fn report(&self) -> CallReport;
    /// Makes one bounded HTTP attempt; every HTTP status has the same outcome.
    async fn hangup(&mut self) -> Result<(), EngineFailure>;
}
