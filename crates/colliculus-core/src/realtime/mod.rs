//! Durable live-work state. Network reads and admission releases belong
//! to the caller; their completion must not delay the terminal transaction.

use crate::{budget::Hold, store::Migration};
use cortexkit_role_media::{
    errors::Failure,
    realtime::{
        CallEndedAnswer, CallEndedRequest, CallReportBody, CallStartedAnswer, CallStartedRequest,
        RealtimePurpose,
    },
    usage::UsageRecord,
};
use cortexkit_role_routing::{account::AccountForAnswer, observe::AccountObserveRequest};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

/// When a stored record ended, or NULL while it runs. SQLite uses the index
/// only for a query that repeats its exact expression.
macro_rules! ended_at_ms {
    () => {
        "CASE WHEN json_valid(CAST(body AS TEXT)) THEN
         CASE WHEN json_extract(CAST(body AS TEXT),'$.terminal')
         THEN json_extract(CAST(body AS TEXT),'$.usage.finished_at_ms') END END"
    };
}

mod prune;
mod service;
pub use service::RealtimeStore;

#[cfg(test)]
mod tests;

pub fn migrations() -> &'static [Migration] {
    &[
        Migration {
            module: "realtime",
            version: 1,
            sql: include_str!("schema.sql"),
        },
        // An index over the stored record, not a column: an older build that
        // opens this store again keeps the index right without knowing of it.
        Migration {
            module: "realtime",
            version: 2,
            sql: concat!(
                "CREATE INDEX realtime_records_ended ON realtime_records(",
                ended_at_ms!(),
                ");
                CREATE INDEX realtime_ended_calls_end ON realtime_ended_calls(ended_at_ms);"
            ),
        },
    ]
}

/// The protocol of calls that earlier versions ran and this one doesn't: the
/// phone dictated or talked over OpenAI's Realtime API. Their records stay in the
/// store for up to 30 days.
pub const RETIRED_PROTOCOL: &str = "openai_realtime";

/// A recorded `realtime.call_started`: its request and answer, for repeats, and
/// the vendor's session it attached.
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
    /// A call of [`RETIRED_PROTOCOL`], phone dictation included. This version only
    /// reads such records: start-up ends one that was still running and publishes
    /// its usage. The stored form must not change, because an older version may
    /// open the store again.
    Call {
        binding: Box<CallBinding>,
        ended_answer: Option<CallEndedAnswer>,
    },
    Gemini(Box<GeminiBinding>),
    OpenaiLive(Box<OpenaiLiveBinding>),
}

/// An `openai_live` call, where Voice and Media creates the vendor session from
/// the phone's WebRTC offer and drives it from its own server connection. The
/// record is reserved before the session create, so one (principal, call_id)
/// never gets a second vendor session. Identity, decision and credential live
/// in the usage template, as on Gemini. Later fields are added with serde
/// defaults so records written by an older build still decode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenaiLiveBinding {
    #[serde(default)]
    pub agent_id: String,
    #[serde(default = "voice_front")]
    pub purpose: RealtimePurpose,
    #[serde(default)]
    pub model: String,
    /// Lowercase hex SHA-256 of the phone's `offer_sdp`. Only the digest is
    /// kept here, because the offer carries the phone's network addresses; an
    /// equal repeat is recognised by comparing digests.
    #[serde(default)]
    pub offer_sha256: String,
    /// The spend-limit hold the call still has to release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_id: Option<Hold>,
    /// Set once the vendor create was sent and may have made a session. This
    /// is the contract's call attach: it sends `started` on the watch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<OpenaiLiveAttach>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_answer: Option<CallEndedAnswer>,
    /// The head-reader lease opened for the call's context still has to end.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lease_end_pending: bool,
    /// The latest cumulative usage from `session.usage.updated`, so an end
    /// without the final `session.closed`, or after a restart, still records
    /// what is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<OpenaiLiveUsage>,
    /// The camera time the phone reported in its `call_ended`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_ms: Option<u64>,
    /// Requests for help (`session.delegation.created` ids) already acted
    /// on, newest last, so a replayed request is never acted on twice.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegations: Vec<String>,
    /// Conversation checkpoint, replaced by the end message when the call ends.
    /// Older builds ignore it and drop it on their next write of this record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript: Option<OpenaiLiveTranscript>,
    /// The end-of-call message still has to reach the Fonso. The record's
    /// [`EndMessage`] says what it is and how far it got.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub transcript_pending: bool,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenaiLiveTranscript {
    pub lines: Vec<OpenaiLiveLine>,
    pub omitted: u64,
    pub marks: BTreeMap<String, TranscriptMark>,
    /// The send id the runner accepted for each hand-off, by hand-off number.
    pub passed_on: BTreeMap<u64, String>,
    pub person_start_ms: Option<u64>,
    pub voice_start_ms: Option<u64>,
}

impl fmt::Debug for OpenaiLiveTranscript {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenaiLiveTranscript")
            .field("lines", &self.lines.len())
            .field("omitted", &self.omitted)
            .field("marks", &self.marks.len())
            .field("passed_on", &self.passed_on.len())
            .finish()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenaiLiveLine {
    pub voice: bool,
    pub text: String,
    pub end_ms: u64,
    pub requests: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptMark {
    Passed,
    /// The delivery is pending or its outcome is unknown.
    NotConfirmed,
    NotPassed,
}

/// The most handled request ids an `openai_live` record keeps; older ones
/// are beyond the vendor's replay window long before this many arrive.
pub const OPENAI_LIVE_DELEGATIONS_MAX: usize = 256;

/// Cumulative voice seconds as the vendor reported them, each a plain
/// decimal string.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenaiLiveUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_seconds: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_seconds: Option<String>,
}

/// What the vendor create returned. Both members are absent when the create's
/// outcome is unknown or its reply was unusable: a session may exist, but
/// there is nothing to answer the phone with or to join.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenaiLiveAttach {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<OpenaiLiveAnswer>,
}

/// The vendor's WebRTC answer, kept with its call so an equal repeat of the
/// token request can be answered again. It carries network addresses, so it
/// is never shown in Debug output, logs or refusals.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OpenaiLiveAnswer(String);

impl OpenaiLiveAnswer {
    pub fn new(answer_sdp: String) -> Self {
        Self(answer_sdp)
    }

    /// Read only to answer the phone that sent the offer.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for OpenaiLiveAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpenaiLiveAnswer(<redacted>)")
    }
}

/// Teardown steps of an ended `openai_live` call, removed one by one so a
/// later attempt resumes only what is left.
pub enum OpenaiLiveDuty {
    Hold,
    LeaseEnd,
    Transcript,
}

/// Progress of a running `openai_live` call, written as it happens so an end
/// after a restart still has it.
pub enum OpenaiLiveChange<'a> {
    Usage(OpenaiLiveUsage),
    Delegation(&'a str),
    Transcript(OpenaiLiveTranscript),
    Video(u64),
    /// A spend-hold extension: the usage match key of a first allowance
    /// that setup could not get, and a hold that the extension reserved.
    Budget {
        budget_id: Option<&'a str>,
        hold_id: Option<&'a Hold>,
    },
}

/// How an `openai_live` call ended. `failure` goes on the ended answer and
/// event only; `incomplete` marks usage that did not come from the vendor's
/// final `session.closed`; `observation` is routing evidence to replay before
/// the admission is released.
#[derive(Debug, Default)]
pub struct OpenaiLiveEnd {
    pub failure: Option<Failure>,
    pub measurements: Vec<cortexkit_role_media::usage::Measurement>,
    pub incomplete: bool,
    pub observation: Option<AccountObserveRequest>,
    /// What the call has to tell the Fonso. Only an attached call had a
    /// conversation, so any other end leaves it out.
    pub message: Option<EndMessage>,
}

/// The message that brings an ended call to its agent. Its texts are deleted
/// once the recipient takes ownership or delivery can no longer be tried.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct EndMessage {
    pub text: String,
    /// The record behind the call's card, which is shown for this message.
    pub card: serde_json::Value,
    /// Every send tried so far, newest last.
    pub sends: Vec<EndSend>,
    /// From when on direct delivery is no longer tried.
    pub until_ms: u64,
    #[serde(default)]
    pub delivery: EndDelivery,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndDelivery {
    #[default]
    Undecided,
    Direct,
    Coordinated(EndCoordination),
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EndCoordination {
    /// The outcome of the card write, fixed before the first handover. The
    /// presence of the card pointer is part of the idempotent request.
    pub card_written: bool,
    pub next_at_ms: u64,
    pub attempts: u32,
}

/// One send of an [`EndMessage`], recorded before it goes out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndSend {
    pub send_id: String,
    pub target: crate::context::HeadSession,
    /// Why it certainly did not arrive.
    pub failure: Option<String>,
}

impl EndMessage {
    /// The send whose outcome isn't known yet.
    pub fn outstanding(&self) -> Option<&EndSend> {
        self.sends.last().filter(|send| send.failure.is_none())
    }
}

impl std::fmt::Debug for EndMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EndMessage")
            .field("sends", &self.sends)
            .field("until_ms", &self.until_ms)
            .finish_non_exhaustive()
    }
}

fn voice_front() -> RealtimePurpose {
    RealtimePurpose::VoiceFront
}

/// Identity, first decision and credential are in the usage template; the
/// original routing admission, its bound and the fork target are on the record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeminiBinding {
    pub agent_id: String,
    pub purpose: RealtimePurpose,
    pub interaction_id: Option<String>,
    pub hold_id: Option<Hold>,
    pub passes: Vec<GeminiPass>,
    /// When the first pass was minted. An older build ignores this member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_pass_at_ms: Option<u64>,
    /// Keep the recorded `call_started` request and answer for idempotent replays.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<Box<CallBinding>>,
    /// Attempt ids cannot be retried even when routing's reply was lost.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub renewal_attempt: u64,
    pub end_reason: Option<GeminiPendingEnd>,
    pub slot_pending: bool,
    pub cancel: Option<GeminiCancel>,
    /// Keep accepted report bodies in application order so a repeated transcript
    /// line ID keeps its first text even when report sequences arrive out of order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reports: Vec<CallReportBody>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handoffs: Vec<GeminiHandOff>,
    /// The agent's messages on a call whose model can't be told anything on its
    /// own, in the order they arrived. An older build ignores this member.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replies: Vec<GeminiReply>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_answer: Option<CallEndedAnswer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice_cleanup: Option<GeminiVoiceCleanup>,
}

/// How long after its first pass a call may go on without `call_started`. The
/// phone can already talk by then, and nothing counts what that costs.
const GEMINI_UNSTARTED_MAX_MS: u64 = 120_000;

impl GeminiBinding {
    /// When the call ends if the phone doesn't report it as started, under a
    /// permission until `admitted_until_ms`. Repeats of the token request renew the
    /// permission, but can't move the end past the time after the first pass.
    pub fn unstarted_until_ms(&self, admitted_until_ms: u64) -> u64 {
        self.first_pass_at_ms.map_or(admitted_until_ms, |first| {
            admitted_until_ms.min(first.saturating_add(GEMINI_UNSTARTED_MAX_MS))
        })
    }
}

/// Keep each line's first applied body, then display those lines by sequence and position.
pub fn gemini_applied_lines(
    reports: &[CallReportBody],
) -> impl Iterator<Item = &cortexkit_role_media::realtime::TranscriptLine> {
    let mut seen = std::collections::HashSet::new();
    let mut lines: Vec<_> = reports
        .iter()
        .flat_map(|report| {
            report
                .transcript
                .iter()
                .enumerate()
                .map(move |(position, line)| (report.seq, position, line))
        })
        .filter(|(_, _, line)| seen.insert(line.line_id.as_str()))
        .collect();
    lines.sort_unstable_by_key(|(seq, position, _)| (*seq, *position));
    lines.into_iter().map(|(_, _, line)| line)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeminiHandOff {
    pub send_id: String,
    pub line_ids: Vec<String>,
    pub attempts: Vec<GeminiHandOffAttempt>,
    pub state: GeminiHandOffState,
}

impl GeminiHandOff {
    pub fn frozen_state(&self) -> GeminiHandOffState {
        use GeminiHandOffState::*;
        if self
            .attempts
            .iter()
            .any(|a| a.accepted && a.failure.is_none())
        {
            Passed
        } else if self.state == Failed
            || (!self.attempts.is_empty() && self.attempts.iter().all(|a| a.failure.is_some()))
        {
            Failed
        } else if self.state == Passed && !self.attempts.iter().any(|a| a.accepted) {
            Passed
        } else {
            Unconfirmed
        }
    }

    /// The attempt that the runner keeps or has delivered. Only a failed attempt
    /// is resent, so there is one at most.
    pub fn accepted_attempt(&self) -> Option<&GeminiHandOffAttempt> {
        self.attempts
            .iter()
            .find(|attempt| attempt.accepted && attempt.failure.is_none())
    }
}

/// A message about one hand-off, held until the voice asks for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeminiReply {
    /// The hand-off's own id, also when the message answered a resend of it.
    pub send_id: String,
    /// False for a progress note.
    pub is_final: bool,
    /// The labelled text; taken out when it's given to the voice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

/// What one check of the held messages gives the voice.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct GeminiCheck {
    /// Oldest first.
    pub texts: Vec<String>,
    /// Held messages that didn't fit.
    pub more: bool,
    /// Requests with a final answer.
    pub answered: usize,
    /// Requests that reached the agent and have no final answer.
    pub open: usize,
    /// Requests without an answer whose delivery to the agent isn't confirmed.
    pub unconfirmed: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeminiHandOffAttempt {
    pub send_id: String,
    pub agent: String,
    pub head: crate::context::HeadSession,
    pub accepted: bool,
    /// The runner accepted it, but the agent's session doesn't have it yet. An
    /// older build ignores this member.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub on_its_way: bool,
    pub failure: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GeminiHandOffState {
    Sending,
    Passed,
    Failed,
    Unconfirmed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeminiVoiceCleanup {
    pub transcript_pending: bool,
    pub lease_end_pending: bool,
    pub purge_pending: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub handoffs_frozen: bool,
    /// Where the first send of the end-of-call message went. Kept for an older
    /// build, which asks there before it sends again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript_target: Option<crate::context::HeadSession>,
}

#[derive(Clone)]
pub enum GeminiEnd<'a> {
    Phone(&'a CallEndedRequest),
    /// The routing admission ran out before a repeat of the token request renewed it.
    /// Without a failure if nobody asked for that.
    Lapse(Option<Failure>),
    SpendLimit(Failure),
    /// Spending can no longer be tracked because a progress write failed.
    Storage(Failure),
    /// Model Catalog withdrew the data the call was opened with.
    CatalogWithdrawn(Failure),
    /// Nobody has said anything for a long time.
    Silence,
    Restart,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeminiPass {
    revoke_suffix: String,
    /// The vendor's actual deadline, not the phone's earlier token expiry.
    pub vendor_expires_at_ms: u64,
}

impl GeminiPass {
    pub fn new(revoke_suffix: &str, vendor_expires_at_ms: u64) -> Option<Self> {
        (revoke_suffix.len() == 64 && revoke_suffix.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then(|| Self {
                revoke_suffix: revoke_suffix.to_owned(),
                vendor_expires_at_ms,
            })
    }

    /// For issuing a revoke only; this suffix is a secret.
    pub fn revoke_suffix(&self) -> &str {
        &self.revoke_suffix
    }
}

impl std::fmt::Debug for GeminiPass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GeminiPass")
            .field("vendor_expires_at_ms", &self.vendor_expires_at_ms)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GeminiPendingEnd {
    AdmissionLapsed,
    CallEnded,
    CreateRefused,
    CreateUnknown,
    MintRefused,
    ModuleRestarted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeminiCancel {
    pub window_start_ms: u64,
    pub next_attempt_at_ms: u64,
}

/// Duties are removed individually so recovery can resume a partial cleanup.
pub enum GeminiDuty<'a> {
    Revoke(&'a GeminiPass),
    Fork(&'a ForkRecord),
    Hold,
    Slot,
    Cancel,
    Transcript,
    LeaseEnd,
    Purge,
}

pub struct OpenaiLiveSetup {
    pub agent_id: String,
    pub purpose: RealtimePurpose,
    pub offer_sha256: String,
    pub fork: ForkRecord,
    pub hold_id: Option<Hold>,
}

pub struct GeminiSetup {
    pub agent_id: String,
    pub purpose: RealtimePurpose,
    pub fork: ForkRecord,
    pub hold_id: Option<Hold>,
}

/// A usage template is kept from setup, but enters the immutable feed only once
/// the engine has stopped. Empty measurements mean no report was received.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub usage: UsageRecord,
    /// Only on calls of the retired protocol: what the second model that wrote
    /// down the person's words cost, published as a usage record of its own.
    #[serde(default)]
    pub transcription_usage: Option<UsageRecord>,
    pub admission: AccountForAnswer,
    pub base_url: String,
    pub renewal_sequence: u64,
    pub work: Work,
    pub terminal: bool,
    pub cleanup_pending: bool,
    /// An expired admission still owes its first finish, but not a second.
    #[serde(default)]
    pub admission_release_attempted: bool,
    /// Routing acknowledged release, or a finish was attempted and its lease lapsed.
    #[serde(default)]
    pub admission_released: bool,
    /// A call is served once the vendor confirmed its attachment, unless it
    /// ends with a vendor-reported error.
    /// Streams are served when their terminal usage is Done.
    #[serde(default)]
    pub admission_served: bool,
    /// Evidence to replay before attempting to finish this admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_failure: Option<AccountObserveRequest>,
    #[serde(default)]
    pub forks: Vec<ForkRecord>,
    /// Only on an ended call whose message to the agent is still under way. An
    /// older build ignores this member, and its next write of the record drops it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_message: Option<Box<EndMessage>>,
}

/// Principal is part of the identity because callers choose call ids in their own scope.
pub fn call_record_id(principal: &str, call_id: &str, provider: &str, model: &str) -> String {
    use sha2::{Digest, Sha256};
    // These fixed ASCII keys sort canonically; serde_json escapes every value.
    let identity = serde_json::json!({"call_id": call_id, "model": model, "principal": principal, "provider": provider});
    format!(
        "call:{:x}",
        Sha256::digest(serde_json::to_vec(&identity).expect("string identity serializes"))
    )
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
