use super::super::{Calls, KeyUse};
use colliculus_core::realtime::{GeminiDuty, Record, Work};
use colliculus_engines::gemini_live::{
    is_refusal, CancelOutcome, GeminiLiveEngine, InteractionRequest,
};
use std::{sync::Arc, time::Duration};

/// How long a cancel or a revoke that didn't get through waits for its next try.
pub(super) const RETRY_MS: u64 = 30_000;
const WINDOW_MS: u64 = 3_600_000;

impl Calls {
    /// The caller that committed the duty (or recovered it after restart) owns
    /// its task. A late creation can start just this duty, not the rest of teardown.
    pub(in crate::realtime::calls) fn spawn_gemini_cancel(
        self: &Arc<Self>,
        record: &Record,
        engine: Arc<dyn GeminiLiveEngine>,
    ) {
        let Work::Gemini(binding) = &record.work else {
            return;
        };
        if binding.cancel.is_some() && binding.interaction_id.is_some() {
            let record = record.clone();
            let service = self.clone();
            self.spawn(async move { service.run_gemini_cancel(record, engine.as_ref()).await });
        }
    }

    async fn run_gemini_cancel(&self, mut record: Record, engine: &dyn GeminiLiveEngine) {
        loop {
            let Work::Gemini(binding) = &record.work else {
                return;
            };
            let (Some(cancel), Some(interaction_id)) = (binding.cancel, &binding.interaction_id)
            else {
                return;
            };
            let until = cancel.window_start_ms.saturating_add(WINDOW_MS);
            let now = self.now();
            let mut fault = None;
            let (code, again) = if now >= until {
                ("window_elapsed", false)
            } else if now < cancel.next_attempt_at_ms {
                let wait = cancel.next_attempt_at_ms.min(until) - now;
                tokio::time::sleep(Duration::from_millis(wait)).await;
                continue;
            } else {
                self.cancel_gemini_attempt(
                    &record,
                    interaction_id,
                    engine,
                    until - now,
                    until,
                    &mut fault,
                )
                .await
            };
            tracing::info!(code, reason = fault, "Gemini interaction cancel");
            if !again {
                self.complete_gemini_duty(&record, GeminiDuty::Cancel);
                return;
            }
            // Persist the next attempt separately from the end anchor so a
            // restart neither resets the window nor jumps ahead of the backoff.
            match self.store.defer_gemini_cancel(
                &record.usage.record_id,
                now.saturating_add(RETRY_MS),
                self.now(),
            ) {
                Ok(updated) => record = updated,
                Err(_) => {
                    tracing::warn!(
                        code = "storage_unavailable",
                        "Gemini cancel retry not saved"
                    );
                    return;
                }
            }
        }
    }

    /// One attempt: its code for the log, and whether to try again. Only success
    /// and Google's clear refusal settle it. The phone talks to Google without this
    /// computer, so a call that isn't stopped goes on costing money.
    async fn cancel_gemini_attempt(
        &self,
        record: &Record,
        interaction_id: &str,
        engine: &dyn GeminiLiveEngine,
        remaining_ms: u64,
        until: u64,
        fault: &mut Option<&'static str>,
    ) -> (&'static str, bool) {
        let bound = self.timeout().min(Duration::from_millis(remaining_ms));
        let attempt = async {
            let Ok(credential) = self
                .credential(
                    &record.usage.provider,
                    &record.admission.account.credential_id,
                    &record.base_url,
                    None,
                    KeyUse::Cleanup,
                )
                .await
            else {
                return ("credential_unavailable", true);
            };
            if self.now() >= until {
                return ("window_elapsed", false);
            }
            // This adapter operation connects and cancels over WebSocket; a
            // REST cancel cannot stop a live interaction.
            match engine
                .cancel(InteractionRequest {
                    base_url: &record.base_url,
                    credential: &credential,
                    interaction_id,
                })
                .await
            {
                Ok(CancelOutcome::Cancelled) => ("cancelled", false),
                Ok(CancelOutcome::Busy) => ("busy", true),
                Err(error) => {
                    *fault = error.fault();
                    ("cancel_failed", !is_refusal(&error))
                }
            }
        };
        tokio::time::timeout(bound, attempt)
            .await
            .unwrap_or(("timeout", true))
    }
}
