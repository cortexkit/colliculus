//! `openai_live` calls on OpenAI GPT-Live, where Voice and Media creates the
//! vendor session from the phone's WebRTC offer with its own key, joins it
//! from its own server connection, and answers the phone with the vendor's
//! WebRTC answer. One record per (principal, call_id) is reserved before the
//! create, so a call id never gets a second vendor session.

use super::{
    call_fork::CallFork,
    claims::{check_protocol, check_same_call, TokenInput},
    *,
};
use crate::realtime::observations::StartReport;
use colliculus_core::{budget::LiveHold, realtime::OpenaiLiveBinding};
use colliculus_engines::{
    openai_live::{LiveSender, OpenaiLiveEngine, MODEL},
    rows::Family,
};
use std::sync::atomic::{AtomicBool, AtomicU64};

mod context;
mod delegation;
mod driver;
mod end;
mod ending;
mod lines;
mod recover;
mod supervisor;
mod text;
mod token;

pub(super) use delegation::Delivery;
pub(super) use ending::Ending;

/// A call whose vendor create was sent, held in memory until it ends.
pub(super) struct LiveCall {
    pub(super) events: broadcast::Sender<WatchEvent>,
    /// Set once the server connection is joined; ending sends `session.close`
    /// through it.
    pub(super) sender: Mutex<Option<Arc<dyn LiveSender>>>,
    /// The call's realtime concurrency slot, freed when the call ends.
    pub(super) permit: Mutex<Option<Permit>>,
    /// Kept for the per-minute extension; the hold's release belongs to the
    /// record's `hold_id`.
    pub(super) hold: Mutex<Option<LiveHold>>,
    /// Becomes true when the call ends, before `session.close` is sent: from
    /// then on nothing is sent, retried or replaced on the connection.
    pub(super) stop: watch::Sender<bool>,
    pub(super) started: StartReport,
    pub(super) call_id: String,
    pub(super) principal: String,
    pub(super) record_id: String,
    /// The Fonso's display name, for the line that says a request was
    /// passed on.
    pub(super) agent_name: String,
    /// The quick-question session, and the head session hand-offs go to.
    pub(super) fork: Arc<CallFork>,
    /// Set once the server connection is joined: work that finishes off the
    /// connection's task (hand-offs and their replies) sends appends here.
    pub(super) outbox: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Outbound>>>,
    pub(super) replies: Mutex<delegation::HandOffReplies>,
    pub(super) yield_refused: AtomicBool,
    /// Hand-offs started on this call, numbering their send ids.
    pub(super) sends: AtomicU64,
    /// A turn of the agent's head session ended since the last read.
    pub(super) turn_dirty: AtomicBool,
    /// The newest board change counter a bus wake announced for this agent.
    pub(super) board_wake: AtomicU64,
    pub(super) context_wake: Notify,
    /// How the call ends, once its server connection is joined.
    pub(super) ending: Arc<Ending>,
    /// Requests handed off to the Fonso whose send the runner accepted and
    /// that have no final reply yet, by request id. They hold off the end
    /// for silence for a while.
    pub(super) unanswered: Mutex<std::collections::HashSet<String>>,
    /// The send id the runner accepted for each hand-off, by its number.
    pub(super) passed_on: Mutex<std::collections::BTreeMap<u64, String>>,
    /// How far each request that was handed off got, by request id.
    pub(super) marks: Mutex<HashMap<String, transcript::Mark>>,
}

impl LiveCall {
    fn new(
        permit: Permit,
        hold: Option<LiveHold>,
        fork: front::Fork,
        agent_name: String,
        record: &Record,
    ) -> Self {
        let call_id = record.usage.call_id.clone().unwrap_or_default();
        let fork = CallFork::new(&record.usage.record_id, &call_id, fork);
        Self {
            events: broadcast::channel(64).0,
            sender: Mutex::default(),
            permit: Mutex::new(Some(permit)),
            hold: Mutex::new(hold),
            stop: watch::channel(false).0,
            started: StartReport::default(),
            call_id,
            principal: record.usage.principal.clone(),
            record_id: record.usage.record_id.clone(),
            agent_name,
            fork: Arc::new(fork),
            outbox: Mutex::default(),
            replies: Mutex::default(),
            yield_refused: AtomicBool::new(false),
            sends: AtomicU64::new(0),
            turn_dirty: AtomicBool::new(false),
            board_wake: AtomicU64::new(0),
            context_wake: Notify::new(),
            ending: Arc::new(Ending::new()),
            unanswered: Mutex::default(),
            passed_on: Mutex::default(),
            marks: Mutex::default(),
        }
    }
}

/// Work that reaches the server connection's task from elsewhere.
pub(super) enum Outbound {
    Append(driver::Append),
    /// The Fonso's reply to a hand-off, said as commentary on its request.
    Reply {
        delegation_id: String,
        /// The Fonso's own words.
        text: String,
        /// The same words as the voice gets them, with their label or pointer.
        said: String,
        /// Set on a progress note, which a newer reply replaces while this one
        /// still waits to be said.
        progress: Option<delegation::Progress>,
    },
}

impl Calls {
    /// A request for a call id already recorded as `openai_live`. Only another
    /// offer than the recorded one ends the call; every other refusal ends nothing.
    pub(super) async fn repeat_openai_live(
        self: &Arc<Self>,
        record: &Record,
        input: &TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let request = &input.request;
        let binding = binding(record)?;
        if record.terminal {
            return Err(permanent("call_id_reuse"));
        }
        check_same_call(record, &binding.agent_id, &binding.purpose, request)?;
        check_protocol(request, &CallProtocol::OpenAiLive)?;
        if request.offer_sdp.as_deref().map(offer_digest).as_ref() != Some(&binding.offer_sha256) {
            // There is no renegotiation: a new offer means the phone lost the
            // call's media connection, so the call and its session end.
            self.end_openai_live_call(record, ending::EndCause::Replaced)
                .await?;
            return Err(permanent("call_id_reuse"));
        }
        self.check_repeat_privacy(record)?;
        match binding.attached.as_ref() {
            Some(attached) => answer(record, attached, input.ttl_ms.ok_or_else(storage)?),
            // Only a record left by a stopped module is reserved without a
            // running create; startup recovery ends it.
            None => Err(unavailable()),
        }
    }

    pub(super) fn openai_live_engine(&self) -> Result<Arc<dyn OpenaiLiveEngine>, Refusal> {
        #[cfg(all(test, feature = "test-fakes"))]
        if let Some(engine) = self.openai_live_adapter.lock().unwrap().clone() {
            return Ok(engine);
        }
        #[cfg(feature = "test-fakes")]
        if let Some(engine) = self.openai_live_injected.clone() {
            return Ok(engine);
        }
        self.inputs
            .rows
            .iter()
            .find(|row| row.family == Family::OpenaiLive && row.engine.model == MODEL)
            .and_then(|row| row.openai_live_adapter(self.timeout()))
            .ok_or_else(|| unsupported("model"))
    }
}

/// The phone's answer: the recorded vendor answer and session id. They are for
/// connecting this call, so they expire like any other key, at the latest with the
/// call's admission lease. A call that is connected goes on.
fn answer(
    record: &Record,
    attached: &colliculus_core::realtime::OpenaiLiveAttach,
    ttl_ms: u64,
) -> Result<TokenAnswer, Refusal> {
    let (Some(session_id), Some(answer_sdp)) = (&attached.vendor_session_id, &attached.answer)
    else {
        return Err(unavailable());
    };
    Ok(TokenAnswer::openai_live(
        record
            .usage
            .started_at_ms
            .saturating_add(ttl_ms)
            .min(record.admission.pin.lease_valid_until_ms),
        record.admission.account.provider.clone(),
        record.usage.model.clone(),
        answer_sdp.expose().into(),
        session_id.clone(),
    ))
}

/// Lowercase hex SHA-256, the only form in which an offer is kept.
fn offer_digest(offer_sdp: &str) -> String {
    format!("{:x}", Sha256::digest(offer_sdp.as_bytes()))
}

/// `final` belongs only to `gemini_live` calls and `video_ms` only to
/// `openai_live` calls; either member on a recorded call of another protocol is
/// refused and ends nothing. With no recorded call, `final` stays an unknown
/// call and `video_ms` is ignored, so the end leaves today's tombstone.
pub(super) fn check_end_members(
    protocol: Option<&CallProtocol>,
    request: &CallEndedRequest,
) -> Result<(), Refusal> {
    let Some(protocol) = protocol else {
        return if request.final_report.is_some() {
            Err(permanent("unknown_call"))
        } else {
            Ok(())
        };
    };
    if request.final_report.is_some() && *protocol != CallProtocol::GeminiLive {
        return Err(super::super::audio::invalid("final"));
    }
    if request
        .video_ms
        .is_some_and(|ms| *protocol != CallProtocol::OpenAiLive || ms > VIDEO_MS_MAX)
    {
        return Err(super::super::audio::invalid("video_ms"));
    }
    Ok(())
}

fn binding(record: &Record) -> Result<&OpenaiLiveBinding, Refusal> {
    match &record.work {
        Work::OpenaiLive(binding) => Ok(binding),
        _ => Err(storage()),
    }
}
