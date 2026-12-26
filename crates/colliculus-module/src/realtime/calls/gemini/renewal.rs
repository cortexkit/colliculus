use super::{
    super::*,
    token::{binding, gemini_bound, pin_bound},
};
use colliculus_engines::gemini_live::GeminiLiveEngine;
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};

/// Shared by a call before and after `call_started`.
pub(in crate::realtime::calls) type RenewalGate = Arc<Renewals>;

#[derive(Default)]
pub(in crate::realtime::calls) struct Renewals {
    gate: tokio::sync::Mutex<()>,
    failed: Mutex<Option<Failed>>,
}

/// That the permission a call has now was not renewed when the phone asked, and the
/// last reason that routing gave.
#[derive(Clone, Default)]
pub(super) struct Failed {
    pub(super) code: Option<String>,
}

impl Renewals {
    /// Held while a renewal is on its way. A call that ends meanwhile releases
    /// its admission only after the reply, so routing never hears a renewal
    /// after the release.
    pub(super) async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.gate.lock().await
    }

    /// `None` if nobody has asked for a renewal since the last one was granted.
    pub(super) fn failed(&self) -> Option<Failed> {
        self.failed.lock().unwrap().clone()
    }
}

impl Calls {
    fn renewal_gate(&self, record_id: &str) -> Option<RenewalGate> {
        // An attach moves the call from the first map to the second while it
        // holds both, so this order can't miss it.
        let pending = self
            .gemini_pending
            .lock()
            .unwrap()
            .get(record_id)
            .map(|resources| resources.renewing.clone());
        pending.or_else(|| {
            self.gemini_live
                .lock()
                .unwrap()
                .get(record_id)
                .map(|live| live.renewing.clone())
        })
    }

    /// Renews the call's one admission for a repeat of `realtime.token`. When
    /// routing doesn't grant that, the call keeps the permission it had.
    ///
    /// The caller holds the call's claim. Each number is reserved before it is
    /// sent, so the next renewal never reuses that of a refusal or a lost reply.
    pub(super) async fn renew_gemini_admission(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
    ) -> Result<Record, Refusal> {
        let id = &record.usage.record_id;
        let Some(gate) = self.renewal_gate(id) else {
            gemini_bound(&self.current_gemini(record)?)?;
            return Err(storage());
        };
        // Release waits for a sent renewal, not for the separate request for a new vendor pass.
        let _renewing = gate.lock().await;
        let bound = self.check_gemini_spend_bound(record, engine)?;
        let record = self.store.reserve_gemini_renewal(id, self.now())?;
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
        gate.failed.lock().unwrap().get_or_insert_default();
        let reply = tokio::time::timeout(
            self.timeout()
                .min(Duration::from_millis(bound.saturating_sub(self.now()))),
            self.inputs.routing.account_for(renewal),
        )
        .await;
        let refusal = match reply {
            Ok(Ok(mut admission)) if admission.account == record.admission.account => {
                admission.admission.id.clone_from(original_id);
                if let Some(renewed) = self.save_gemini_renewal(&record, admission, bound)? {
                    *gate.failed.lock().unwrap() = None;
                    if let Some(live) = self.gemini_live.lock().unwrap().get(id) {
                        live.renewed.notify_one();
                    }
                    return Ok(renewed);
                }
                not_renewed()
            }
            Ok(Err(refusal)) => {
                if let Some(code) = crate::realtime::routing_code(&refusal) {
                    *gate.failed.lock().unwrap() = Some(Failed { code: Some(code) });
                }
                renewal_refusal(refusal, self.now())
            }
            // Another account, or no answer in time: routing named no reason.
            Ok(Ok(_)) | Err(_) => not_renewed(),
        };
        self.check_gemini_spend_bound(&record, engine)?;
        Err(refusal)
    }

    /// Saves routing's answer unless it came after the permission had lapsed or
    /// is out of date itself. A call that ended meanwhile keeps the new pin only
    /// for its release, and refuses the repeat.
    fn save_gemini_renewal(
        &self,
        record: &Record,
        admission: AccountForAnswer,
        bound: u64,
    ) -> Result<Option<Record>, Refusal> {
        // Expiry reads the pin and ends an unattached call under this lock.
        let _pending = self.gemini_pending.lock().unwrap();
        let current = self.current_gemini(record)?;
        let now = self.now();
        if !current.terminal && (now >= bound || now >= pin_bound(&current, &admission.pin)?) {
            return Ok(None);
        }
        let sequence = binding(record)?.renewal_attempt;
        let updated = self.store.update_gemini_admission(
            &record.usage.record_id,
            admission,
            sequence,
            now,
        )?;
        gemini_bound(&updated)?;
        Ok(Some(updated))
    }
}

/// Routing's own code and class when it gave one.
fn renewal_refusal(mut refusal: Refusal, now_ms: u64) -> Refusal {
    if !refusal.detail.members.contains_key("routing_code") {
        return not_renewed();
    }
    let until = ["until_ms", "reset_at_ms"]
        .iter()
        .find_map(|key| refusal.detail.members.get(*key)?.as_u64());
    if let Some(until) = until {
        refusal.detail.retry_after_ms = Some(until.saturating_sub(now_ms));
    }
    refusal
}

fn not_renewed() -> Refusal {
    Refusal::new(
        "routing_refused".into(),
        "routing did not renew the call's admission".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}
