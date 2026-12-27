//! Calls that an earlier version ran over a protocol this one no longer has.
//! Their records only need their last duties: an unfinished one ends at start-up
//! with the usage recorded so far, its admission is released and its
//! quick-question forks are ended.

use super::*;

impl Calls {
    /// The store already ended the call and published its usage.
    pub(super) async fn recover_retired(self: &Arc<Self>, record: Record) {
        let delivery = super::super::observations::Observations::new(&self.inputs);
        let release = delivery.begin_release(&record, None).await;
        let service = self.clone();
        self.spawn(async move {
            delivery.retry_release(release).await;
            for fork in &record.forks {
                if let Some(front) = &service.front {
                    let _ = (front.runner)(&fork.target).fork_end(&fork.fork_id).await;
                }
                let _ = service
                    .store
                    .remove_fork(&record.usage.record_id, fork, service.now());
            }
            let _ = service.store.clear_cleanup(&record.usage.record_id);
        });
    }

    /// Such a call has always ended, so its watch answers only that.
    pub(super) fn retired_watch(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<CallWatch, Refusal> {
        let record = self
            .store
            .retired_call(principal, call_id)?
            .ok_or_else(|| permanent("unknown_call"))?;
        let Work::Call {
            ended_answer: Some(answer),
            ..
        } = &record.work
        else {
            return Err(storage());
        };
        Ok(CallWatch {
            initial: ended_event(answer, record.usage.finished_at_ms),
            replay: Vec::new(),
            events: broadcast::channel(1).1,
            provider: record.usage.provider,
            model: record.usage.model,
        })
    }
}
