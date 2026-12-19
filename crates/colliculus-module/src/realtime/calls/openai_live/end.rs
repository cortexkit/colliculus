//! Ending an `openai_live` call and its teardown, and the call's watch.
//! Each teardown step is recorded as done on its own, so a repeated or
//! resumed teardown only does what is left.

use super::{binding, token::close, *};
use crate::realtime::observations::Observations;
use colliculus_core::realtime::{OpenaiLiveDuty, OpenaiLiveEnd};

impl Calls {
    /// Ends the call once. The first end commits the ended answer (and the
    /// usage record of an attached call), sends `ended` on the watch, closes a
    /// joined session and starts the teardown; a later end returns the same
    /// answer and does nothing else.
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
            // Final usage from `session.closed` is not read yet, so an
            // attached call's record is always marked incomplete.
            end.incomplete |= binding(&current)?.attached.is_some();
            let (ended, first) = self.store.end_openai_live(id, end, self.now())?;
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
            self.resume_openai_live_teardown(ended);
        }
        Ok(answer)
    }

    /// Releases the spend hold and the routing admission, ends the
    /// quick-question session and the head-reader lease. The steps don't
    /// wait on each other's failures.
    pub(super) fn resume_openai_live_teardown(self: &Arc<Self>, record: Record) {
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
                    if service.budget.release(hold_id).await.is_ok() {
                        service.complete_openai_live_duty(&record, OpenaiLiveDuty::Hold);
                    }
                }
            };
            let release = async {
                if !record.admission_released {
                    Observations::new(&service.inputs)
                        .release_record(&record, None)
                        .await;
                }
                service.end_openai_live_forks(&record).await;
            };
            let lease = async {
                if let Some(call_id) = record
                    .usage
                    .call_id
                    .as_deref()
                    .filter(|_| binding.lease_end_pending)
                {
                    service.end_lease(&binding.agent_id, call_id).await;
                    service.complete_openai_live_duty(&record, OpenaiLiveDuty::LeaseEnd);
                }
            };
            tokio::join!(hold, release, lease);
        });
    }

    async fn end_openai_live_forks(&self, record: &Record) {
        let Some(front) = &self.front else {
            return;
        };
        for fork in &record.forks {
            let runner = (front.runner)(&fork.target);
            let ended =
                match tokio::time::timeout(self.timeout(), runner.fork_end(&fork.fork_id)).await {
                    Ok(Ok(_)) => true,
                    // The runner may have accepted the end before a crash.
                    Ok(Err(error)) => {
                        matches!(runtime::error_kind(&error), "fork_ended" | "unknown_fork")
                    }
                    Err(_) => false,
                };
            if ended
                && self
                    .store
                    .remove_fork(&record.usage.record_id, fork)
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
    /// or joining this call, so the end never races the attach commit.
    pub(in crate::realtime::calls) async fn openai_live_ended(
        self: &Arc<Self>,
        principal: &str,
        call_id: &str,
    ) -> Result<CallEndedAnswer, Refusal> {
        let mut claim = self.claim(principal, call_id);
        claim.wait().await;
        let record = self
            .store
            .openai_live_binding(principal, call_id)?
            .ok_or_else(storage)?;
        self.end_openai_live(&record, OpenaiLiveEnd::default())
            .await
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
            });
        }
        let live = calls.get(&record.usage.record_id).ok_or_else(storage)?;
        Ok(CallWatch {
            initial,
            replay: Vec::new(),
            events: live.events.subscribe(),
        })
    }
}
