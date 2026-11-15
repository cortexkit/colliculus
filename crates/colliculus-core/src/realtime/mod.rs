//! Durable live-work state. Network reads, hangups and admission releases belong
//! to the caller; their completion must not delay the terminal transaction.

use crate::store::Migration;
use cortexkit_role_media::{
    realtime::{CallEndedAnswer, CallStartedAnswer, CallStartedRequest},
    usage::UsageRecord,
};
use cortexkit_role_routing::account::AccountForAnswer;
use serde::{Deserialize, Serialize};

mod service;
pub use service::RealtimeStore;

#[cfg(test)]
mod tests;

pub fn migrations() -> &'static [Migration] {
    &[Migration {
        module: "realtime",
        version: 1,
        sql: include_str!("schema.sql"),
    }]
}

/// Only a confirmed attach may create this durable binding. The request's
/// vendor_session_id names the vendor call; vendor_session_id below is the
/// session id that the server-side binding check confirmed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallBinding {
    pub request: CallStartedRequest,
    pub answer: CallStartedAnswer,
    pub vendor_session_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Work {
    Stream {
        started: bool,
    },
    Call {
        binding: Box<CallBinding>,
        ended_answer: Option<CallEndedAnswer>,
    },
}

/// A usage template is kept from setup, but enters the immutable feed only once
/// the engine has stopped. Empty measurements mean no report was received.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub usage: UsageRecord,
    pub admission: AccountForAnswer,
    pub base_url: String,
    pub renewal_sequence: u64,
    pub work: Work,
    pub terminal: bool,
    pub cleanup_pending: bool,
    #[serde(default)]
    pub forks: Vec<ForkRecord>,
}

/// A fork keeps the session where it was prepared, even after head relocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkRecord {
    pub fork_id: String,
    pub target: crate::context::HeadSession,
}

/// The authentication key may be used by the token codec, never logged.
#[derive(Clone)]
pub struct TokenReferenceKey(pub(super) [u8; 32]);

impl TokenReferenceKey {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Debug for TokenReferenceKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenReferenceKey([REDACTED])")
    }
}
