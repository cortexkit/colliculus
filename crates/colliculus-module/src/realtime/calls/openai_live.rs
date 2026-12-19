//! `openai_live` calls on OpenAI GPT-Live, where Voice and Media creates the
//! vendor session from the phone's WebRTC offer. The vendor session create is
//! not wired yet: a fresh request still runs the checks that come before it and
//! then refuses as an unserved model, so it holds, admits and creates nothing.

use super::{claims::protocol_unsupported, *};
use colliculus_core::realtime::OpenaiLiveBinding;

impl Calls {
    /// A first request for this call id, holding its claim with no call recorded.
    pub(super) fn fresh_openai_live(
        &self,
        principal: &str,
        request: &TokenRequest,
    ) -> Result<TokenAnswer, Refusal> {
        self.available(principal, &request.call_id)?;
        // The token handler skips this check for requests routed by call, so
        // a fresh request repeats it here, as Gemini's first request does.
        self.check_purpose_model(request)?;
        if request.purpose != RealtimePurpose::VoiceFront {
            return Err(unsupported("model"));
        }
        if !request.offers_protocol(&CallProtocol::OpenAiLive) {
            return Err(protocol_unsupported(
                &CallProtocol::OpenAiLive,
                &request.model,
            ));
        }
        Err(unsupported("model"))
    }

    /// A request, of any model, for a call id already recorded as `openai_live`.
    /// None of these refusals ends the call.
    pub(super) fn repeat_openai_live(
        &self,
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
        // Answering an equal offer with the recorded answer needs the stored
        // vendor answer, which arrives with the session create.
        Err(permanent("call_id_reuse"))
    }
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
