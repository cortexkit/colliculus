use super::super::*;
use std::collections::{HashSet, VecDeque};

/// The contract's limit on the text of a `say` event.
const SAY_MAX_BYTES: usize = 16_384;

#[derive(Default)]
pub(in crate::realtime::calls) struct RelayReports {
    /// Accept a reply only from the agent and session that received its send attempt.
    pub(in crate::realtime::calls) reply_targets: HashMap<String, (String, String)>,
    seen_replies: HashSet<(String, String)>,
    said: HashSet<String>,
    pending: VecDeque<WatchEvent>,
    next_say: u64,
}

impl RelayReports {
    fn acknowledge(&mut self, said: Vec<String>) {
        self.said.extend(said);
        self.pending.retain(|event| {
            event
                .say_id
                .as_ref()
                .is_none_or(|id| !self.said.contains(id))
        });
    }

    pub(super) fn replay(&self) -> Vec<WatchEvent> {
        self.pending.iter().cloned().collect()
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
        if self
            .store
            .apply_gemini_report(&record.usage.record_id, body, self.now())?
        {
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
        for live in attached.values() {
            let mut reports = live.reports.lock().unwrap();
            let Some((agent, session)) = reports.reply_targets.get(&reply.send_id) else {
                continue;
            };
            if agent != &reply.agent_id || session != &reply.session {
                continue;
            }
            if !reports
                .seen_replies
                .insert((reply.send_id.clone(), reply.call_key.clone()))
            {
                return Some(received("duplicate", Some(&live.call_id), None));
            }
            reports.next_say += 1;
            let id = format!("say-{}", reports.next_say);
            if !reports.said.contains(&id) {
                let text = reply.gemini_text(SAY_MAX_BYTES);
                let event = WatchEvent::new(WatchType::Say, live.call_id.clone(), self.now())
                    .with_say(id, text);
                reports.pending.push_back(event.clone());
                let _ = live.events.send(event);
            }
            return Some(received("accepted", Some(&live.call_id), None));
        }
        None
    }
}
