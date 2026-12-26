use super::super::{storage, Calls, Permit};
use super::renewal::RenewalGate;
use colliculus_core::realtime::{GeminiPass, GeminiPendingEnd, Record, Work};
use colliculus_engines::gemini_live::{GeminiLiveEngine, MintedPass};
use cortexkit_role_media::errors::Refusal;
use cortexkit_role_routing::observe::AccountObserveRequest;
use std::sync::Arc;

impl Calls {
    pub(in crate::realtime::calls) fn persist_gemini_pass(
        &self,
        record_id: &str,
        minted: &MintedPass,
    ) -> Result<Record, Refusal> {
        let pass = GeminiPass::new(minted.revoke_id.expose(), minted.vendor_expires_at_ms)
            .ok_or_else(storage)?;
        self.store.record_gemini_pass(record_id, pass, self.now())
    }

    pub(in crate::realtime::calls) fn end_gemini_pending(
        self: &Arc<Self>,
        record_id: &str,
        reason: GeminiPendingEnd,
        observation: Option<AccountObserveRequest>,
        permit: &mut Option<Permit>,
        renewing: Option<RenewalGate>,
        engine: Option<Arc<dyn GeminiLiveEngine>>,
    ) -> Result<(), Refusal> {
        let record = self
            .store
            .end_pending_gemini(record_id, reason, observation, self.now())?;
        // The slot belongs to the binding, not to the vendor duties. Dropping
        // it does not wait for routing, the fork, the vault, or a busy cancel.
        drop(permit.take());
        if let Some(record) = record {
            if matches!(&record.work, Work::Gemini(binding) if binding.first_pass_at_ms.is_some()) {
                // With a pass the phone could talk to Google without telling this
                // computer, and nobody here can find out whether it did.
                tracing::info!(
                    call_id = record.usage.call_id.as_deref(),
                    record_id = record.usage.record_id,
                    code = "spend_unknown",
                    "Gemini call ended without having been reported as started"
                );
            }
            self.resume_ended_gemini_duties(record, engine, None, renewing);
        }
        Ok(())
    }

    pub(in crate::realtime::calls) fn recover_gemini_pending(
        self: &Arc<Self>,
        record: Record,
        engine: Option<Arc<dyn GeminiLiveEngine>>,
    ) -> Result<(), Refusal> {
        if !matches!(record.work, Work::Gemini(_)) {
            return Err(storage());
        }
        if record.terminal {
            self.resume_gemini_duties(record, engine);
            Ok(())
        } else {
            self.end_gemini_pending(
                &record.usage.record_id,
                GeminiPendingEnd::ModuleRestarted,
                None,
                &mut None,
                None,
                engine,
            )
        }
    }
}
