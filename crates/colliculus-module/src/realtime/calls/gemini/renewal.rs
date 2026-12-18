use super::{
    super::*,
    token::{binding, gemini_bound, Claim, PendingResources},
};
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};

impl Calls {
    pub(super) async fn start_gemini_call(
        &self,
        record: Record,
        resources: PendingResources,
        claim: Claim,
    ) {
        let admission_id = &record.admission.admission.id;
        let start = AccountObserveRequest::new(
            format!("{admission_id}/started"),
            ObserveKind::AdmissionStarted,
        )
        .with_admission_id(admission_id)
        .with_run_id(record.usage.call_id.as_deref().expect("attached call id"))
        .with_observed_at_ms(self.now());
        let _ =
            tokio::time::timeout(self.timeout(), self.inputs.routing.account_observe(start)).await;
        let _ = self.renew_gemini_admission(&record).await;
        drop(claim);
        drop(record);

        // This is where the call can start its lease-expiry timer and arrange
        // teardown. Use the pin in the store even if the first renewal failed.
        std::future::pending::<()>().await;
        drop(resources);
    }

    /// The caller holds the per-call lock. Reserve each ordinal before sending
    /// so the next attempt cannot replay a refusal or a reply we never received.
    pub(super) async fn renew_gemini_admission(&self, record: &Record) -> Result<Record, Refusal> {
        let bound = gemini_bound(record)?;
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
            &record.usage.record_id,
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
        gemini_bound(&self.current_gemini(&record)?)?;
        let now = self.now();
        let Ok(Ok(mut admission)) = reply else {
            return Err(unavailable());
        };
        if admission.account != record.admission.account
            || now >= bound
            || now >= admission.pin.lease_valid_until_ms
        {
            return Err(unavailable());
        }
        admission.admission.id.clone_from(original_id);
        self.store
            .update_gemini_admission(&record.usage.record_id, admission, sequence, now)
    }
}
