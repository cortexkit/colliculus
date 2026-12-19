//! OpenAI's GPT-Live sessions, where Voice and Media creates the call with the
//! phone's WebRTC offer and then drives it over OpenAI's server connection.
//! Routing, vault reads and durable call state belong to the caller.

use std::{fmt, sync::Arc, time::Duration};

use async_trait::async_trait;
use reqwest::Client;
use serde_json::Value;

use crate::engine::{EngineCredential, EngineFailure};

mod wire;

pub use wire::{create_url, join_url};

#[cfg(test)]
mod tests;

pub const MODEL: &str = "gpt-live-1.2";
/// The session's request path under the catalog's `wire.api` prefix.
pub const PATH: &str = "live/sessions";
/// OpenAI's own default for `audio.output.voice`.
pub const DEFAULT_VOICE: &str = "marin";

/// Output voices by API name, titled for the settings picker. OpenAI's voice
/// table lists every name below except the default, which the session accepts
/// as well. Titles carry the language and, where the table gives one, the
/// regional influence, so a person can find a voice that suits their language.
pub const CALL_VOICES: &[(&str, &str)] = &[
    (DEFAULT_VOICE, "Marin"),
    ("yomna", "Yomna (Arabic, Egyptian)"),
    ("nader", "Nader (Arabic, Egyptian)"),
    ("pearl", "Pearl (English, Australian)"),
    ("quartz", "Quartz (English, Australian)"),
    ("ripple", "Ripple (English, Australian)"),
    ("halo", "Halo (English, British)"),
    ("vesper", "Vesper (English, British)"),
    ("aabha", "Aabha (English, Indian)"),
    ("willow", "Willow (English, Irish)"),
    ("stone", "Stone (English, Irish)"),
    ("gleam", "Gleam (English, North American)"),
    ("meridian", "Meridian (English, North American)"),
    ("bossa", "Bossa (Portuguese, Brazilian)"),
    ("tempo", "Tempo (Portuguese, Brazilian)"),
    ("beacon", "Beacon (English, Filipino)"),
    ("delta", "Delta (English, Southern U.S.)"),
    ("cinder", "Cinder (English, Southern U.S.)"),
    ("calandria", "Calandria (Spanish, Argentine)"),
    ("compas", "Compás (Spanish, Argentine)"),
    ("hornero", "Hornero (Spanish, Argentine)"),
    ("luciernaga", "Luciérnaga (Spanish, Mexican)"),
    ("destello", "Destello (Spanish, Mexican)"),
    ("senda", "Senda (Spanish, Spain)"),
    ("lino", "Lino (Spanish, Spain)"),
    ("nuri", "Nuri (German)"),
    ("juni", "Juni (German)"),
    ("flitz", "Flitz (German)"),
    ("brise", "Brise (French)"),
    ("sillage", "Sillage (French)"),
    ("nira", "Nira (Hindi)"),
    ("harema", "Harema (Japanese)"),
    ("shida", "Shida (Japanese)"),
    ("noeul", "Noeul (Korean)"),
    ("sandeul", "Sandeul (Korean)"),
    ("bailin", "Bailin (Mandarin Chinese)"),
    ("tanyang", "Tanyang (Mandarin Chinese)"),
    ("yaz", "Yaz (Turkish)"),
    ("orkun", "Orkun (Turkish)"),
];

/// The media contract's bound on a vendor session id (`media.realtime.offer`).
pub const SESSION_ID_MAX: usize = 256;

/// The vendor's WebRTC answer. It carries network addresses, so it goes only
/// to the phone that sent the offer and to the call's own record; Debug never
/// shows it.
#[derive(Clone, PartialEq, Eq)]
pub struct AnswerSdp(String);

impl AnswerSdp {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    /// Read only to store the answer with its call or return it to the phone.
    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Debug for AnswerSdp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AnswerSdp(<redacted>)")
    }
}

pub struct CreateRequest<'a> {
    /// The catalog's wire.api prefix, not its full request URL.
    pub base_url: &'a str,
    pub credential: &'a EngineCredential,
    pub instructions: &'a str,
    /// Earlier conversation for the session's start, sent as one developer
    /// message; empty sends no history.
    pub history: &'a str,
    pub voice: &'a str,
    /// The phone's complete WebRTC offer, checked by the caller.
    pub offer_sdp: &'a str,
}

#[derive(Debug)]
pub struct Created {
    /// Opaque, kept unchanged, 1 to [`SESSION_ID_MAX`] bytes.
    pub session_id: String,
    /// At most `SDP_MAX` bytes.
    pub answer_sdp: AnswerSdp,
}

#[derive(Debug)]
pub enum CreateError {
    /// OpenAI refused the request, so no session exists.
    Refused(EngineFailure),
    /// A session may exist, but no usable session id and answer came back:
    /// the request was lost, timed out or failed on OpenAI's side, or the
    /// reply was malformed or out of bounds.
    Unknown(EngineFailure),
}

pub struct JoinRequest<'a> {
    /// The catalog's wire.api prefix the session was created under.
    pub base_url: &'a str,
    pub credential: &'a EngineCredential,
    pub session_id: &'a str,
}

/// Commands sent on the server connection. Each send carries a fresh
/// `event_id` that is never reused, even across joins.
#[derive(Clone, PartialEq, Eq)]
pub enum Command {
    /// `session.close`: end the session; OpenAI answers `session.closed`.
    Close,
    /// `session.thinking.append`: context the voice may use without saying
    /// it now. `None` sends a `null` delegation id, for session-wide context.
    Thinking {
        delegation_id: Option<String>,
        content: String,
    },
    /// `session.commentary.append`: text for the voice to say, which it may
    /// paraphrase.
    Commentary {
        delegation_id: Option<String>,
        content: String,
    },
}

// The content of an append is the call's own words, so Debug shows only its size.
impl fmt::Debug for Command {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, delegation_id, content) = match self {
            Self::Close => return formatter.write_str("Close"),
            Self::Thinking {
                delegation_id,
                content,
            } => ("Thinking", delegation_id, content),
            Self::Commentary {
                delegation_id,
                content,
            } => ("Commentary", delegation_id, content),
        };
        formatter
            .debug_struct(name)
            .field("delegation_id", delegation_id)
            .field("content_bytes", &content.len())
            .finish()
    }
}

/// Cumulative voice usage, as `session.usage.updated` and `session.closed`
/// report it (`{"active_seconds", "paused_seconds", "seconds"}`). Each value
/// is the vendor's number written as a plain decimal string, so it can be
/// recorded without rounding; a member that is absent, negative or not a
/// number is `None`, and unknown members are ignored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveUsage {
    pub active_seconds: Option<String>,
    pub paused_seconds: Option<String>,
    pub seconds: Option<String>,
}

impl LiveUsage {
    /// Reads the `usage` object of a usage event.
    pub fn read(usage: &Value) -> Self {
        let decimal = |name: &str| wire::decimal(usage.get(name)?);
        Self {
            active_seconds: decimal("active_seconds"),
            paused_seconds: decimal("paused_seconds"),
            seconds: decimal("seconds"),
        }
    }
}

/// An event from the server connection. Reflected audio is skipped by the
/// reader and never surfaces here.
#[derive(Debug, Clone, PartialEq)]
pub enum LiveEvent {
    /// `session.closed`, with OpenAI's reason and final usage when it gave
    /// them.
    Closed {
        reason: Option<String>,
        usage: Option<LiveUsage>,
    },
    /// Any other event, by its `type`.
    Other { kind: String, event: Value },
}

#[async_trait]
pub trait LiveSender: Send + Sync {
    /// Sends one command and returns the `event_id` it carried.
    async fn send(&self, command: Command) -> Result<String, EngineFailure>;
}

#[async_trait]
pub trait LiveConnection: Send {
    fn sender(&self) -> Arc<dyn LiveSender>;
    /// The next event, or `None` once the connection has closed or failed.
    async fn next_event(&mut self) -> Option<LiveEvent>;
}

#[async_trait]
pub trait OpenaiLiveEngine: Send + Sync {
    /// One attempt, never retried: a create that may have reached OpenAI
    /// would otherwise risk a second paid session. The caller validates
    /// routing before reading the credential.
    async fn create(&self, request: CreateRequest<'_>) -> Result<Created, CreateError>;
    /// Opens the server connection (`/attach`) to a created session. One
    /// attempt; the caller owns retries and their deadline.
    async fn join(
        &self,
        request: JoinRequest<'_>,
    ) -> Result<Box<dyn LiveConnection>, EngineFailure>;
}

pub struct OpenaiLive {
    client: Client,
    timeout: Duration,
}

impl OpenaiLive {
    pub fn new(timeout: Duration) -> Self {
        #[cfg(test)]
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        Self {
            // A create must not be replayed, and a redirect must not forward the key.
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()
                .expect("HTTP client initialization"),
            timeout,
        }
    }
}
