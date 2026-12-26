//! The Agent Coordination operation that takes ownership of a finished call's text.

use super::PeerError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const METHOD: &str = "voice.call_deliver";
pub(crate) const DELIVERY: &str = "voice-call-delivery/v1";
pub(crate) const WAKE: &str = "voice-call-wake/v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    Direct,
    Wait,
    Coordinate(String),
}

#[async_trait]
pub trait CallDeliveryPeer: Send + Sync {
    async fn discover(&self) -> Route;
    async fn deliver(&self, module_id: &str, params: Value) -> Result<Vec<u8>, PeerError>;
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub agent_id: String,
    pub call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_record: Option<NoticeRecord>,
    pub said_at_ms: u64,
    pub send_id: String,
    pub text: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NoticeRecord {
    pub id: String,
    pub writer: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Accepted,
    Duplicate,
    Final(&'static str),
    Rejected(&'static str),
    Retry,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Reply {
    Result { result: Accepted },
    Error { error: Error },
    Bare(Accepted),
}

#[derive(Deserialize)]
struct Accepted {
    accepted: bool,
    #[serde(default)]
    duplicate: bool,
}

#[derive(Deserialize)]
struct Error {
    code: String,
}

pub(crate) fn outcome(reply: Result<Vec<u8>, PeerError>) -> Outcome {
    match reply {
        Ok(bytes) => match serde_json::from_slice::<Reply>(&bytes) {
            Ok(Reply::Result { result } | Reply::Bare(result)) if result.accepted => {
                if result.duplicate {
                    Outcome::Duplicate
                } else {
                    Outcome::Accepted
                }
            }
            Ok(Reply::Error { error }) => refusal(&error.code),
            _ => Outcome::Retry,
        },
        Err(PeerError::Refused(body)) => body["code"]
            .as_str()
            .or_else(|| body["error"]["code"].as_str())
            .map_or(Outcome::Retry, refusal),
        Err(_) => Outcome::Retry,
    }
}

fn refusal(code: &str) -> Outcome {
    match code {
        "voice_call_unknown" => Outcome::Final("voice_call_unknown"),
        "voice_call_over" => Outcome::Final("voice_call_over"),
        "voice_call_conflict" => Outcome::Final("voice_call_conflict"),
        "agent_gone" => Outcome::Final("agent_gone"),
        "not_permitted" => Outcome::Rejected("not_permitted"),
        "request_invalid" => Outcome::Rejected("request_invalid"),
        _ => Outcome::Retry,
    }
}

#[cfg(test)]
mod tests;
