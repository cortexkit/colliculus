use super::{
    super::*,
    token::{binding, gemini_bound},
};
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};

impl Calls {
    /// The caller holds the per-call lock. Reserve each ordinal before sending
    /// so the next attempt cannot replay a refusal or a reply we never received.
    pub(super) async fn renew_gemini_admission(&self, record: &Record) -> Result<Record, Refusal> {
        let live = self
            .gemini_live
            .lock()
            .unwrap()
            .get(&record.usage.record_id)
            .cloned();
        let Some(live) = live else {
            gemini_bound(&self.current_gemini(record)?)?;
            return Err(storage());
        };
        // Release waits for a sent renewal, not for the separate request for a new vendor pass.
        let _renewing = live.renewing.lock().await;
        let current = self.current_gemini(record)?;
        let bound = gemini_bound(&current)?;
        let now = self.now();
        if now >= bound {
            return Err(unavailable());
        }
        let record = self
            .store
            .reserve_gemini_renewal(&record.usage.record_id, now)?;
        let original_id = &record.admission.admission.id;
        let sequence = binding(&record)?.renewal_attempt;
        let renewal = AccountForRequest::new(
            &record.admission.account.provider,
            &record.usage.model,
            tokens::admission_key(original_id),
            format!("{original_id}/renew/{sequence}"),
        )
        .with_mode(AccountMode::Renew)
        .with_expected_pin(ExpectedPin {
            id: record.admission.pin.id.clone(),
            generation: record.admission.pin.generation,
        })
        .with_hold_wait_max_s(0);
        let reply = tokio::time::timeout(
            self.timeout()
                .min(Duration::from_millis(bound.saturating_sub(self.now()))),
            self.inputs.routing.account_for(renewal),
        )
        .await;
        let current = self.current_gemini(&record)?;
        let now = self.now();
        if let Ok(Ok(mut admission)) = reply {
            if admission.account == record.admission.account
                && (current.terminal || (now < bound && now < admission.pin.lease_valid_until_ms))
            {
                admission.admission.id.clone_from(original_id);
                let updated = self.store.update_gemini_admission(
                    &record.usage.record_id,
                    admission,
                    sequence,
                    now,
                )?;
                gemini_bound(&updated)?;
                live.renewed.notify_one();
                return Ok(updated);
            }
        }
        gemini_bound(&current)?;
        Err(unavailable())
    }
}
