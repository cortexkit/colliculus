use super::super::{Calls, KeyUse};
use super::{cancel::RETRY_MS, renewal::RenewalGate, GeminiLive, STORE_RETRY};
use crate::realtime::observations::Observations;
use colliculus_core::realtime::{GeminiDuty, GeminiPass, Record, Work};
use colliculus_engines::gemini_live::{is_refusal, GeminiLiveEngine, InteractionRequest, RevokeId};
use std::{sync::Arc, time::Duration};

impl Calls {
    pub(super) fn resume_gemini_duties(
        self: &Arc<Self>,
        record: Record,
        engine: Option<Arc<dyn GeminiLiveEngine>>,
    ) {
        self.resume_ended_gemini_duties(record, engine, None, None);
    }

    /// `live` and `renewing` belong to a call that ended while this process ran it.
    pub(super) fn resume_ended_gemini_duties(
        self: &Arc<Self>,
        record: Record,
        engine: Option<Arc<dyn GeminiLiveEngine>>,
        live: Option<Arc<GeminiLive>>,
        renewing: Option<RenewalGate>,
    ) {
        let Work::Gemini(binding) = &record.work else {
            return;
        };
        if !record.terminal || !record.cleanup_pending {
            return;
        }
        if binding.slot_pending {
            // The live caller already dropped its permit; on restart there is no permit.
            self.complete_gemini_duty(&record, GeminiDuty::Slot);
        }
        if let Some(engine) = &engine {
            self.spawn_gemini_cancel(&record, engine.clone());
        }
        if binding.voice_cleanup.is_some() {
            let service = self.clone();
            let cleanup = record.clone();
            let live = live.clone();
            self.spawn(async move { service.finish_gemini_voice(&cleanup, live).await });
        }
        let service = self.clone();
        self.spawn(async move {
            let Work::Gemini(binding) = &record.work else {
                return;
            };
            let release = async {
                let current = if let Some(renewing) = &renewing {
                    let _renewing = renewing.lock().await;
                    // Finish must use the newest same-account pin even when
                    // routing returned it after the call ended.
                    loop {
                        if let Ok(current) = service.current_gemini(&record) {
                            break current;
                        }
                        tokio::time::sleep(STORE_RETRY).await;
                    }
                } else {
                    record.clone()
                };
                service
                    .release_gemini_and_end_forks(&current, live.as_deref())
                    .await;
            };
            let hold = async {
                let _extending = match &live {
                    Some(live) => Some(live.extending.lock().await),
                    None => None,
                };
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
                        service.complete_gemini_duty(&record, GeminiDuty::Hold);
                    }
                }
            };
            let revokes = async {
                if let (Some(engine), Some(interaction_id)) = (&engine, &binding.interaction_id) {
                    // Side by side, so that one that has to be tried again doesn't
                    // hold up the others.
                    let mut tries = Vec::new();
                    for pass in &binding.passes {
                        let engine = engine.as_ref();
                        tries.push(service.revoke_gemini_pass(
                            &record,
                            interaction_id,
                            engine,
                            pass,
                        ));
                    }
                    futures_util::future::join_all(tries).await;
                }
            };
            tokio::join!(release, hold, revokes);
        });
    }

    /// Brings the call's message to its agent and ends the call's lease.
    async fn finish_gemini_voice(&self, record: &Record, live: Option<Arc<GeminiLive>>) {
        let Work::Gemini(binding) = &record.work else {
            return;
        };
        let Some(cleanup) = &binding.voice_cleanup else {
            return;
        };
        if cleanup.transcript_pending {
            let message = self.gemini_end_message(record, live.as_deref()).await;
            drop(live);
            match message {
                Ok(Some(message)) => {
                    self.finish_end_message(record, message).await;
                    return;
                }
                // Nobody said anything.
                Ok(None) => self.delete_end_message(record).await,
                Err(_) => {
                    tracing::warn!(
                        code = "storage_unavailable",
                        "Gemini transcript checkpoint not saved"
                    );
                    return;
                }
            }
        } else if cleanup.purge_pending {
            self.complete_gemini_duty(record, GeminiDuty::Purge);
        }
        self.finish_end_lease(record).await;
    }

    async fn release_gemini_and_end_forks(&self, record: &Record, live: Option<&GeminiLive>) {
        if !record.admission_released {
            // Retry under the original admission id. This returns after the
            // acknowledgement (or lease lapse) is durable, not just sent.
            Observations::new(&self.inputs)
                .release_record(record, live.map(|live| &live.started))
                .await;
        }
        for fork in &record.forks {
            if self.end_recorded_fork(fork).await {
                self.complete_gemini_duty(record, GeminiDuty::Fork(fork));
            }
        }
    }

    /// Tries until Google has revoked the pass or clearly refuses to, or the pass
    /// has expired by itself. Also used for a pass minted while the end was committing.
    pub(super) async fn revoke_gemini_pass(
        &self,
        record: &Record,
        interaction_id: &str,
        engine: &dyn GeminiLiveEngine,
        pass: &GeminiPass,
    ) {
        loop {
            let mut fault = None;
            let attempt =
                self.revoke_gemini_attempt(record, interaction_id, engine, pass, &mut fault);
            let (code, again) = tokio::time::timeout(self.timeout(), attempt)
                .await
                .unwrap_or(("timeout", true));
            tracing::info!(code, reason = fault, "Gemini pass revoke");
            if !again {
                self.complete_gemini_duty(record, GeminiDuty::Revoke(pass));
                return;
            }
            let left = pass.vendor_expires_at_ms.saturating_sub(self.now());
            tokio::time::sleep(Duration::from_millis(left.min(RETRY_MS))).await;
        }
    }

    /// One attempt: its code for the log, and whether to try again.
    async fn revoke_gemini_attempt(
        &self,
        record: &Record,
        interaction_id: &str,
        engine: &dyn GeminiLiveEngine,
        pass: &GeminiPass,
        fault: &mut Option<&'static str>,
    ) -> (&'static str, bool) {
        let Some(revoke_id) = RevokeId::from_suffix(pass.revoke_suffix()) else {
            return ("invalid_revoke_id", false);
        };
        if self.now() >= pass.vendor_expires_at_ms {
            return ("expired", false);
        }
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
        if self.now() >= pass.vendor_expires_at_ms {
            return ("expired", false);
        }
        let request = InteractionRequest {
            base_url: &record.base_url,
            credential: &credential,
            interaction_id,
        };
        match engine.revoke(request, &revoke_id).await {
            Ok(()) => ("revoked", false),
            Err(error) => {
                *fault = error.fault();
                ("revoke_failed", !is_refusal(&error))
            }
        }
    }

    pub(super) fn complete_gemini_duty(&self, record: &Record, duty: GeminiDuty<'_>) {
        if self
            .store
            .complete_gemini_duty(&record.usage.record_id, duty, self.now())
            .is_err()
        {
            tracing::warn!(
                code = "storage_unavailable",
                "Gemini cleanup marker not saved"
            );
        }
    }
}
