use super::super::{Calls, KeyUse};
use super::{renewal::RenewalGate, GeminiLive, STORE_RETRY};
use crate::realtime::observations::Observations;
use colliculus_core::realtime::{GeminiDuty, GeminiPass, Record, Work};
use colliculus_engines::gemini_live::{GeminiLiveEngine, InteractionRequest, RevokeId};
use std::sync::Arc;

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
                    if service.budget.release(hold_id).await.is_ok() {
                        service.complete_gemini_duty(&record, GeminiDuty::Hold);
                    }
                }
            };
            let revokes = async {
                if let (Some(engine), Some(interaction_id)) = (&engine, &binding.interaction_id) {
                    for pass in &binding.passes {
                        service
                            .revoke_gemini_pass(&record, interaction_id, engine.as_ref(), pass)
                            .await;
                    }
                }
            };
            tokio::join!(release, hold, revokes);
        });
    }

    /// Ends the call's lease and brings its message to the agent.
    async fn finish_gemini_voice(&self, record: &Record, live: Option<Arc<GeminiLive>>) {
        let Work::Gemini(binding) = &record.work else {
            return;
        };
        let Some(cleanup) = &binding.voice_cleanup else {
            return;
        };
        let mut message = None;
        if cleanup.transcript_pending {
            match self.gemini_end_message(record, live.as_deref()).await {
                Ok(Some(kept)) => message = Some(kept),
                // Nobody said anything.
                Ok(None) => self.finish_end_message(record).await,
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
        drop(live);
        if cleanup.lease_end_pending {
            // The lease is what lets the module send, so the first try goes first.
            // Later ones take a lease of their own.
            if let Some(first) = message.take() {
                message = self.try_end_message(record, first, false).await;
            }
            let call_id = record.usage.call_id.as_deref().unwrap_or_default();
            self.end_lease(&binding.agent_id, call_id).await;
            self.complete_gemini_duty(record, GeminiDuty::LeaseEnd);
        }
        if let Some(message) = message {
            self.follow_end_message(record, message).await;
        }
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

    /// Also used for a pass minted while the end was committing.
    pub(in crate::realtime::calls) async fn revoke_gemini_pass(
        &self,
        record: &Record,
        interaction_id: &str,
        engine: &dyn GeminiLiveEngine,
        pass: &GeminiPass,
    ) {
        let mut fault = None;
        let attempt = async {
            let Some(revoke_id) = RevokeId::from_suffix(pass.revoke_suffix()) else {
                return "invalid_revoke_id";
            };
            if self.now() >= pass.vendor_expires_at_ms {
                return "expired";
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
                return "credential_unavailable";
            };
            if self.now() >= pass.vendor_expires_at_ms {
                return "expired";
            }
            match engine
                .revoke(
                    InteractionRequest {
                        base_url: &record.base_url,
                        credential: &credential,
                        interaction_id,
                    },
                    &revoke_id,
                )
                .await
            {
                Ok(()) => "revoked",
                Err(error) => {
                    fault = error.fault();
                    "revoke_failed"
                }
            }
        };
        let code = tokio::time::timeout(self.timeout(), attempt)
            .await
            .unwrap_or("timeout");
        tracing::info!(code, reason = fault, "Gemini pass revoke");
        if matches!(code, "revoked" | "expired") {
            self.complete_gemini_duty(record, GeminiDuty::Revoke(pass));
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
