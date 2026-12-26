use super::{super::*, relay::voice_front_binding, GeminiLive};
use colliculus_engines::gemini_live::LiveModel;
use std::collections::{HashSet, VecDeque};

/// The contract's limit on the text of a `say` event.
const SAY_MAX_BYTES: usize = 16_384;

#[derive(Default)]
pub(in crate::realtime::calls) struct RelayReports {
    /// Accept a reply only from the agent and session that received its send attempt.
    pub(in crate::realtime::calls) reply_targets: HashMap<String, (String, String)>,
    /// The hand-off each send attempt belongs to, by the attempt's own id.
    pub(in crate::realtime::calls) requests: HashMap<String, String>,
    seen_replies: HashSet<(String, String)>,
    /// The hand-offs whose final answer came.
    answered: HashSet<String>,
    said: HashSet<String>,
    pending: VecDeque<Say>,
    next_say: u64,
}

/// Something for the voice that the phone hasn't reported as said.
struct Say {
    event: WatchEvent,
    /// The hand-off that this is only a progress note on.
    progress_on: Option<String>,
}

impl RelayReports {
    fn acknowledge(&mut self, said: Vec<String>) {
        self.said.extend(said);
        self.pending.retain(|say| {
            say.event
                .say_id
                .as_ref()
                .is_none_or(|id| !self.said.contains(id))
        });
    }

    pub(super) fn replay(&self) -> Vec<WatchEvent> {
        self.pending.iter().map(|say| say.event.clone()).collect()
    }

    /// Has the phone give `text` to the voice, again after a reconnect until the
    /// phone reports that it did.
    fn say(&mut self, live: &GeminiLive, at_ms: u64, text: String, progress_on: Option<String>) {
        self.next_say += 1;
        let id = format!("say-{}", self.next_say);
        if self.said.contains(&id) {
            return;
        }
        let event = WatchEvent::new(WatchType::Say, live.call_id.clone(), at_ms).with_say(id, text);
        self.pending.push_back(Say {
            event: event.clone(),
            progress_on,
        });
        let _ = live.events.send(event);
    }

    /// Whether the agent has replied to a hand-off, whichever of its sends it named.
    fn replied(&self, hand_off: &str) -> bool {
        self.seen_replies
            .iter()
            .any(|(send_id, _)| self.requests.get(send_id).map(String::as_str) == Some(hand_off))
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
}

impl Calls {
    pub(crate) fn gemini_call_report(
        &self,
        principal: &str,
        request: CallReportRequest,
    ) -> Result<CallReportAnswer, Refusal> {
        // A watch must not snapshot the replay queue between a durable acknowledgement
        // and removing the acknowledged speech. This is also the terminal commit lock.
        let attached = self.gemini_live.lock().unwrap();
        let record = self.attached_gemini_relay(principal, &request.call_id)?;
        let ack = CallReportAnswer::new(request.seq);
        if record.terminal {
            return Ok(ack);
        }
        let live = attached.get(&record.usage.record_id).ok_or_else(storage)?;
        let body = request.into_body();
        let said = body.said.clone();
        let reports = &voice_front_binding(&record)?.reports;
        let new_line = body.transcript.iter().any(|line| {
            let mut known = reports.iter().flat_map(|report| &report.transcript);
            !line.text.trim().is_empty() && known.all(|known| known.line_id != line.line_id)
        });
        let now = self.now();
        if self
            .store
            .apply_gemini_report(&record.usage.record_id, body, now)?
        {
            // Usage events can come while nobody speaks, too, so only what was said
            // shows that the call is in use.
            if new_line {
                live.active(now);
            }
            live.reports.lock().unwrap().acknowledge(said);
        }
        Ok(ack)
    }

    pub(in crate::realtime::calls) fn gemini_voice_reply(
        &self,
        reply: &reply::VoiceReply,
        received: impl Fn(&'static str, Option<&str>, Option<&str>) -> &'static str,
    ) -> Option<&'static str> {
        let attached = self.gemini_live.lock().unwrap();
        for (record_id, live) in attached.iter() {
            let mut reports = live.reports.lock().unwrap();
            let Some((agent, session)) = reports.reply_targets.get(&reply.send_id) else {
                continue;
            };
            if agent != &reply.agent_id || session != &reply.session {
                continue;
            }
            let seen = (reply.send_id.clone(), reply.call_key.clone());
            if reports.seen_replies.contains(&seen) {
                return Some(received("duplicate", Some(&live.call_id), None));
            }
            let request = reports.requests.get(&reply.send_id);
            let request = request.unwrap_or(&reply.send_id).clone();
            if !reply.is_final() && reports.answered.contains(&request) {
                reports.seen_replies.insert(seen);
                return Some(received(
                    "accepted",
                    Some(&live.call_id),
                    Some("already_answered"),
                ));
            }
            live.active(self.now());
            if live.model == LiveModel::Duplex1 {
                // Nothing can be sent into this call, so the message waits for
                // the voice's next check. One that can't be saved isn't marked
                // as seen, so sending it again can still succeed.
                if self.hold_gemini_reply(record_id, reply).is_err() {
                    return Some(received(
                        "no_call",
                        Some(&live.call_id),
                        Some("storage_unavailable"),
                    ));
                }
                reports.seen_replies.insert(seen);
                if reply.is_final() {
                    reports.answered.insert(request);
                }
                return Some(received("accepted", Some(&live.call_id), None));
            }
            reports.seen_replies.insert(seen);
            // A phone that reconnects shouldn't hear what is out of date.
            reports
                .pending
                .retain(|say| say.progress_on.as_ref() != Some(&request));
            let progress_on = if reply.is_final() {
                reports.answered.insert(request);
                None
            } else {
                Some(request)
            };
            let text = reply.gemini_text(SAY_MAX_BYTES);
            reports.say(live, self.now(), text, progress_on);
            return Some(received("accepted", Some(&live.call_id), None));
        }
        None
    }

    /// Tells the voice that a request it may have called passed on never got to
    /// the agent. Nothing to do once the call has ended.
    pub(super) fn correct_gemini_voice(&self, record_id: &str, send_id: &str, text: &str) {
        let attached = self.gemini_live.lock().unwrap();
        let Some(live) = attached.get(record_id) else {
            return;
        };
        let text = reply::gemini_correction(text);
        if live.model == LiveModel::Duplex1 {
            let held = self
                .store
                .hold_gemini_reply(record_id, send_id, true, text, self.now());
            if held.is_err() {
                tracing::warn!(
                    call_id = live.call_id,
                    code = "storage_unavailable",
                    "Gemini correction not held"
                );
            }
            return;
        }
        let mut reports = live.reports.lock().unwrap();
        reports.say(live, self.now(), text, None);
    }

    /// Tells the voice that a request it called passed on may not have arrived.
    /// Duplex takes nothing into a running call; there the next check of the replies
    /// counts the request as not confirmed. A reply proves that the agent has it.
    pub(super) fn doubt_gemini_hand_off(&self, record_id: &str, send_id: &str) {
        let attached = self.gemini_live.lock().unwrap();
        let Some(live) = attached.get(record_id) else {
            return;
        };
        let mut reports = live.reports.lock().unwrap();
        if live.model == LiveModel::Duplex1 || reports.replied(send_id) {
            return;
        }
        let text = reply::gemini_doubt(HAND_OFF_TIMEOUT_RESULT);
        reports.say(live, self.now(), text, None);
    }
}
