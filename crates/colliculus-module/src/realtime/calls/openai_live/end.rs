//! Ending an `openai_live` call and its teardown, and the call's watch.
//! Each teardown step is recorded as done on its own, so a repeated or
//! resumed teardown only does what is left.

use super::{
    binding,
    ending::{add_camera_time, EndCause, TRANSCRIPT_LOST},
    token::close,
    *,
};
use crate::realtime::{
    notice::{self, Conversation},
    observations::Observations,
};
use colliculus_core::realtime::{EndMessage, OpenaiLiveChange, OpenaiLiveDuty, OpenaiLiveEnd};

/// What an ended call sends the Fonso: the transcript message, and the
/// conversation for the call's card.
pub(super) struct EndTranscript {
    pub(super) message: String,
    pub(super) conversation: Conversation,
}

impl EndTranscript {
    /// There were no saved words to recover for this attached call.
    pub(super) fn lost() -> Self {
        Self {
            message: TRANSCRIPT_LOST.into(),
            conversation: Conversation::default(),
        }
    }

    /// What the call's record keeps while the message is on its way to the Fonso.
    pub(super) fn keep(&self, usage: &UsageRecord, video_ms: Option<u64>) -> EndMessage {
        let camera = video_ms.map(|ms| ms > 0);
        let card = notice::from_call(usage, camera, &self.conversation);
        end_message::end_message(usage, self.message.clone(), &card)
    }
}

impl Calls {
    /// Ends at once a call that no task drives: one whose server connection
    /// was never joined. The first end commits the ended answer (and the
    /// usage record of an attached call), sends `ended` on the watch and
    /// starts the teardown; a later end returns the same answer and does
    /// nothing else.
    pub(super) async fn end_openai_live(
        self: &Arc<Self>,
        record: &Record,
        mut end: OpenaiLiveEnd,
    ) -> Result<CallEndedAnswer, Refusal> {
        let id = &record.usage.record_id;
        let (ended, live) = {
            let mut calls = self.openai_live.lock().unwrap();
            let current = self
                .store
                .openai_live_binding(
                    &record.usage.principal,
                    record.usage.call_id.as_deref().ok_or_else(storage)?,
                )?
                .ok_or_else(storage)?;
            // This path runs only when no task reads the server connection,
            // so `session.closed` was never read: an attached call's record
            // is incomplete.
            end.incomplete |= binding(&current)?.attached.is_some();
            let now = self.now();
            add_camera_time(&mut end, &current, now)?;
            let (ended, first) = self.store.end_openai_live(id, end, now)?;
            (ended, first.then(|| calls.remove(id)))
        };
        let binding = binding(&ended)?;
        let answer = binding.ended_answer.clone().ok_or_else(storage)?;
        if let Some(live) = live {
            if let Some(live) = &live {
                // Stops the connection's work before `session.close` goes out.
                live.stop.send_replace(true);
            }
            if binding.attached.is_some() {
                if let Some(live) = &live {
                    let _ = live
                        .events
                        .send(ended_event(&answer, ended.usage.finished_at_ms));
                }
            }
            let sender = live
                .as_ref()
                .and_then(|live| live.sender.lock().unwrap().take());
            if let Some(live) = &live {
                drop(live.permit.lock().unwrap().take());
            }
            if let Some(sender) = sender {
                close(sender.as_ref(), &ended).await;
            }
            let started = live.map(|live| live.started.clone());
            self.resume_openai_live_teardown(ended, started);
        }
        Ok(answer)
    }

    /// Closes the quick-question session, releases the spend hold and the
    /// routing admission, brings the end-of-call message to the Fonso and ends
    /// the head-reader lease that permits access to the agent's session. Usage
    /// was written with the end. Independent steps don't wait on each other's failures.
    pub(super) fn resume_openai_live_teardown(
        self: &Arc<Self>,
        record: Record,
        started: Option<StartReport>,
    ) {
        let Work::OpenaiLive(binding) = &record.work else {
            return;
        };
        if !record.terminal || !record.cleanup_pending {
            return;
        }
        let service = self.clone();
        let binding = binding.clone();
        self.spawn(async move {
            let hold = async {
                if let Some(hold_id) = &binding.hold_id {
                    if matches!(
                        service
                            .budget
                            .release(
                                hold_id,
                                colliculus_core::budget::ReleaseUse::MayHaveBeenSent
                            )
                            .await,
                        Ok(_) | Err(colliculus_core::budget::Unanswered::OtherOwner)
                    ) {
                        service.complete_openai_live_duty(&record, OpenaiLiveDuty::Hold);
                    }
                }
            };
            let release = async {
                if !record.admission_released {
                    Observations::new(&service.inputs)
                        .release_record(&record, started.as_ref())
                        .await;
                }
                service.end_openai_live_forks(&record).await;
            };
            let message = async {
                if let Some(message) = record.end_message.as_deref().cloned() {
                    service.finish_end_message(&record, message).await;
                } else {
                    service.finish_end_lease(&record).await;
                }
            };
            tokio::join!(hold, release, message);
        });
    }

    async fn end_openai_live_forks(&self, record: &Record) {
        for fork in &record.forks {
            if self.end_recorded_fork(fork).await
                && self
                    .store
                    .remove_fork(&record.usage.record_id, fork, self.now())
                    .is_err()
            {
                tracing::warn!(
                    code = "storage_unavailable",
                    "GPT-Live cleanup marker not saved"
                );
            }
        }
    }

    fn complete_openai_live_duty(&self, record: &Record, duty: OpenaiLiveDuty) {
        if self
            .store
            .complete_openai_live_duty(&record.usage.record_id, duty)
            .is_err()
        {
            tracing::warn!(
                code = "storage_unavailable",
                "GPT-Live cleanup marker not saved"
            );
        }
    }

    /// The phone's `call_ended`. It waits for a token request still creating
    /// or joining this call, so the end never races the attach commit. The
    /// camera time is kept with the record; an ended call keeps its answer
    /// and changes nothing.
    pub(in crate::realtime::calls) async fn openai_live_ended(
        self: &Arc<Self>,
        principal: &str,
        call_id: &str,
        video_ms: Option<u64>,
    ) -> Result<CallEndedAnswer, Refusal> {
        let mut claim = self.claim(principal, call_id);
        claim.wait().await;
        let record = self
            .store
            .openai_live_binding(principal, call_id)?
            .ok_or_else(storage)?;
        if let Some(answer) = &binding(&record)?.ended_answer {
            return Ok(answer.clone());
        }
        if let Some(video_ms) = video_ms {
            match self
                .store
                .change_openai_live(&record.usage.record_id, OpenaiLiveChange::Video(video_ms))
            {
                Ok(_) => {}
                // Ended meanwhile: the end below returns its answer.
                Err(error) if error.code == "call_id_reuse" => {}
                Err(error) => return Err(error),
            }
        }
        self.end_openai_live_call(&record, EndCause::Phone).await
    }

    /// An attached call's watch: `started`, then `ended` once it ends. An
    /// ended call replays both.
    pub(in crate::realtime::calls) fn openai_live_watch(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<CallWatch, Refusal> {
        // Holding the map lock gives the watch either a live subscription or
        // the committed end, never both copies of the ended event.
        let calls = self.openai_live.lock().unwrap();
        let record = self
            .store
            .openai_live_binding(principal, call_id)?
            .ok_or_else(|| permanent("unknown_call"))?;
        let binding = binding(&record)?;
        if binding.attached.is_none() {
            return Err(permanent("unknown_call"));
        }
        let initial = WatchEvent::new(
            WatchType::Started,
            call_id.into(),
            record.usage.started_at_ms,
        );
        if let Some(answer) = &binding.ended_answer {
            return Ok(CallWatch {
                initial,
                replay: vec![ended_event(answer, record.usage.finished_at_ms)],
                events: broadcast::channel(1).1,
                provider: record.usage.provider,
                model: record.usage.model,
            });
        }
        let live = calls.get(&record.usage.record_id).ok_or_else(storage)?;
        Ok(CallWatch {
            initial,
            replay: Vec::new(),
            events: live.events.subscribe(),
            provider: record.usage.provider,
            model: record.usage.model,
        })
    }
}
