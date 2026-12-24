use super::{super::*, token::binding, usage};
use colliculus_core::realtime::{GeminiEnd, GeminiPendingEnd};

impl Calls {
    pub(in crate::realtime::calls) fn gemini_watch(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<CallWatch, Refusal> {
        // Taking the commit lock gives the watch either a live subscription
        // or the terminal answer, never two copies of the ended event.
        let attached = self.gemini_live.lock().unwrap();
        let record = self
            .store
            .gemini_binding(principal, call_id)?
            .ok_or_else(|| permanent("unknown_call"))?;
        let binding = binding(&record)?;
        if binding.attached.is_none() {
            return Err(permanent("unknown_call"));
        }
        if let Some(answer) = &binding.ended_answer {
            return Ok(CallWatch {
                initial: ended_event(answer, record.usage.finished_at_ms),
                replay: Vec::new(),
                events: broadcast::channel(1).1,
            });
        }
        let live = attached.get(&record.usage.record_id).ok_or_else(storage)?;
        let replay = live.reports.lock().unwrap().replay();
        Ok(CallWatch {
            initial: WatchEvent::new(
                WatchType::Started,
                call_id.into(),
                record.usage.started_at_ms,
            ),
            replay,
            events: live.events.subscribe(),
        })
    }

    pub(in crate::realtime::calls) fn gemini_ended(
        self: &Arc<Self>,
        record: Record,
        request: CallEndedRequest,
    ) -> Result<CallEndedAnswer, Refusal> {
        {
            // Pending expiry and attach share this lock with a phone end.
            let mut pending = self.gemini_pending.lock().unwrap();
            let current = self.current_gemini(&record)?;
            if binding(&current)?.attached.is_none() {
                let id = &current.usage.record_id;
                self.finish_gemini_setup(
                    id,
                    &mut pending,
                    self.gemini_engine().ok(),
                    GeminiPendingEnd::CallEnded,
                    None,
                )?;
                // The stored answer says so when a restart had ended the call.
                return self
                    .store
                    .call_ended_answer(&current.usage.principal, &request.call_id)?
                    .ok_or_else(storage);
            }
        }
        self.commit_gemini_end(&record, GeminiEnd::Phone(&request))?
            .ok_or_else(storage)
    }

    /// Also used for an attached record returned by startup recovery, where
    /// there is no in-memory state and the store still owns every durable duty.
    pub(in crate::realtime::calls) fn commit_gemini_end(
        self: &Arc<Self>,
        record: &Record,
        cause: GeminiEnd<'_>,
    ) -> Result<Option<CallEndedAnswer>, Refusal> {
        let mut attached = self.gemini_live.lock().unwrap();
        let id = &record.usage.record_id;
        let engine = self.gemini_engine().ok();
        let read_usage = engine
            .as_ref()
            .map_or(usage::read as _, |engine| engine.usage_reader(usage::read));
        let Some((committed, first)) =
            self.store
                .end_attached_gemini(id, cause, self.now(), read_usage)?
        else {
            return Ok(None);
        };
        let answer = binding(&committed)?
            .ended_answer
            .clone()
            .ok_or_else(storage)?;
        if first {
            let live = attached.remove(id);
            if let Some(live) = &live {
                live.finish(&answer, committed.usage.finished_at_ms);
            }
            drop(attached);
            let renewing = live.as_ref().map(|live| live.renewing.clone());
            self.resume_ended_gemini_duties(committed, engine, live, renewing);
        }
        Ok(Some(answer))
    }
}
