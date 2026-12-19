//! `openai_live` calls on OpenAI GPT-Live, where Voice and Media creates the
//! vendor session from the phone's WebRTC offer with its own key, joins it
//! from its own server connection, and answers the phone with the vendor's
//! WebRTC answer. One record per (principal, call_id) is reserved before the
//! create, so a call id never gets a second vendor session.

use super::{claims::protocol_unsupported, *};
use colliculus_core::{budget::LiveHold, realtime::OpenaiLiveBinding};
use colliculus_engines::{
    openai_live::{LiveSender, OpenaiLiveEngine, MODEL},
    rows::Family,
};

mod context;
mod end;
mod token;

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
}

impl LiveCall {
    fn new(permit: Permit, hold: Option<LiveHold>) -> Self {
        Self {
            events: broadcast::channel(64).0,
            sender: Mutex::default(),
            permit: Mutex::new(Some(permit)),
            hold: Mutex::new(hold),
        }
    }
}

impl Calls {
    /// A request, of any model, for a call id already recorded as
    /// `openai_live`. Protocol and member refusals end nothing; any other
    /// offer than the recorded one ends the call.
    pub(super) async fn repeat_openai_live(
        self: &Arc<Self>,
        record: &Record,
        request: &TokenRequest,
    ) -> Result<TokenAnswer, Refusal> {
        let binding = binding(record)?;
        if !request.offers_protocol(&CallProtocol::OpenAiLive) {
            return Err(protocol_unsupported(
                &CallProtocol::OpenAiLive,
                &request.model,
            ));
        }
        for (matches, field) in [
            (request.model == binding.model, "model"),
            (request.agent_id == binding.agent_id, "agent_id"),
            (request.purpose == binding.purpose, "purpose"),
        ] {
            if !matches {
                return Err(super::super::audio::invalid(field));
            }
        }
        if record.terminal {
            return Err(permanent("call_id_reuse"));
        }
        if request.offer_sdp.as_deref().map(offer_digest).as_ref() != Some(&binding.offer_sha256) {
            // There is no renegotiation: a new offer means the phone lost the
            // call's media connection, so the call and its session end.
            self.end_openai_live(record, Default::default()).await?;
            return Err(permanent("call_id_reuse"));
        }
        match binding.attached.as_ref() {
            Some(attached) => answer(record, attached),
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
        self.inputs
            .rows
            .iter()
            .find(|row| row.family == Family::OpenaiLive && row.engine.model == MODEL)
            .and_then(|row| row.openai_live_adapter(self.timeout()))
            .ok_or_else(|| unsupported("model"))
    }
}

/// The phone's answer: the recorded vendor answer and session id, valid as
/// long as the call's admission lease.
fn answer(
    record: &Record,
    attached: &colliculus_core::realtime::OpenaiLiveAttach,
) -> Result<TokenAnswer, Refusal> {
    let (Some(session_id), Some(answer_sdp)) = (&attached.vendor_session_id, &attached.answer)
    else {
        return Err(unavailable());
    };
    Ok(TokenAnswer::openai_live(
        record.admission.pin.lease_valid_until_ms,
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
