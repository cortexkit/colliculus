//! What keeps a GPT-Live call paid for and admitted while it runs: the
//! routing admission is renewed at half its lease, the call ends when the
//! lease runs out, and the spend hold is extended every minute; a refused
//! extension ends the call with the spend limit's failure. A withdrawn model
//! catalog ends it too, because every turn would use its data again.

use super::{ending::EndCause, LiveCall, *};
use colliculus_core::{budget, realtime::OpenaiLiveChange};
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};

/// The longest sleep between checks of the module clock.
const TICK_MS: u64 = 100;

impl Calls {
    pub(super) async fn supervise_openai_live(
        self: Arc<Self>,
        live: Arc<LiveCall>,
        mut record: Record,
    ) {
        let mut stop = live.stop.subscribe();
        let mut hold = live.hold.lock().unwrap().take();
        let mut renew_at = halfway(&record.admission, self.now());
        // Routing's last code for not renewing the permission the call has now.
        let mut refused: Option<String> = None;
        loop {
            if *stop.borrow_and_update() || live.ending.decided() {
                return;
            }
            if self.inputs.catalog.withdrawn() {
                live.ending.request(EndCause::CatalogWithdrawn);
                return;
            }
            let now = self.now();
            let lease = record.admission.pin.lease_valid_until_ms;
            if now >= lease {
                let failure = crate::realtime::lapse_failure(refused.as_deref());
                live.ending.request(EndCause::Lapse(failure));
                return;
            }
            if let Some(hold) = hold.as_mut().filter(|hold| hold.due(now)) {
                if let Err(cause) = self.extend_openai_live_hold(&record, hold, now).await {
                    live.ending.request(cause);
                    return;
                }
                continue;
            }
            let budget_at = hold.as_ref().map_or(u64::MAX, budget::LiveHold::next_at_ms);
            if now >= renew_at {
                renew_at = match self
                    .renew_openai_live(&mut record, &mut refused, budget_at)
                    .await
                {
                    Ok(true) => halfway(&record.admission, self.now()),
                    Ok(false) => self
                        .now()
                        .saturating_add(self.inputs.config.renewal_retry_ms.max(1)),
                    Err(cause) => {
                        live.ending.request(cause);
                        return;
                    }
                };
                continue;
            }
            let next = budget_at.min(renew_at).min(lease);
            let wait = next.saturating_sub(now).clamp(1, TICK_MS);
            tokio::select! {
                _ = stop.changed() => {},
                _ = tokio::time::sleep(Duration::from_millis(wait)) => {},
            }
        }
    }

    /// One minute more of spend hold. A first allowance or hold that setup
    /// could not get is written to the record; a write that fails releases
    /// the new hold and ends the call.
    async fn extend_openai_live_hold(
        &self,
        record: &Record,
        hold: &mut budget::LiveHold,
        now: u64,
    ) -> Result<(), EndCause> {
        match hold.extend(now).await {
            Ok(budget_id) => {
                let budget_id = budget_id.map(str::to_owned);
                let hold_id = hold.take_hold();
                if budget_id.is_none() && hold_id.is_none() {
                    return Ok(());
                }
                let written = self.store.change_openai_live(
                    &record.usage.record_id,
                    OpenaiLiveChange::Budget {
                        budget_id: budget_id.as_deref(),
                        hold_id: hold_id.as_ref(),
                    },
                );
                match written {
                    Ok(_) => Ok(()),
                    Err(error) => {
                        if let Some(hold_id) = hold_id {
                            let _ = self
                                .budget
                                .release(&hold_id, budget::ReleaseUse::MayHaveBeenSent)
                                .await;
                        }
                        if error.code == "call_id_reuse" {
                            // The call already ended; nothing is left to extend.
                            return Ok(());
                        }
                        Err(EndCause::storage(error))
                    }
                }
            }
            Err(limit) => Err(EndCause::SpendLimit(budget::failure(&limit, self.now()))),
        }
    }

    /// Renews the admission with the routing peer, as a running OpenAI call
    /// does. `Ok(false)` is a renewal to retry later; each attempt uses a new
    /// ordinal, so a reply that was lost is never replayed.
    async fn renew_openai_live(
        &self,
        record: &mut Record,
        refused: &mut Option<String>,
        budget_at: u64,
    ) -> Result<bool, EndCause> {
        record.renewal_sequence += 1;
        let original = record.admission.admission.id.clone();
        let renewal = AccountForRequest::new(
            &record.admission.account.provider,
            &record.usage.model,
            tokens::admission_key(&original),
            format!("{original}/renew/{}", record.renewal_sequence),
        )
        .with_mode(AccountMode::Renew)
        .with_expected_pin(ExpectedPin {
            id: record.admission.pin.id.clone(),
            generation: record.admission.pin.generation,
        })
        .with_hold_wait_max_s(0);
        let until = record.admission.pin.lease_valid_until_ms;
        let reply = tokio::time::timeout(
            self.timeout().min(Duration::from_millis(
                until.min(budget_at).saturating_sub(self.now()),
            )),
            self.inputs.routing.account_for(renewal),
        )
        .await;
        let mut admission = match reply {
            Ok(Ok(admission)) => admission,
            Ok(Err(refusal)) => {
                if let Some(code) = crate::realtime::routing_code(&refusal) {
                    *refused = Some(code);
                }
                return Ok(false);
            }
            Err(_) => return Ok(false),
        };
        if self.now() >= until || admission.account != record.admission.account {
            return Ok(false);
        }
        // The record keeps the original admission id for its release.
        admission.admission.id = original;
        match self.store.update_admission(
            &record.usage.record_id,
            admission.clone(),
            record.renewal_sequence,
        ) {
            Ok(()) => {
                record.admission = admission;
                *refused = None;
                Ok(true)
            }
            Err(error) => Err(EndCause::storage(error)),
        }
    }
}

fn halfway(admission: &AccountForAnswer, now: u64) -> u64 {
    now.saturating_add(admission.pin.lease_valid_until_ms.saturating_sub(now) / 2)
        .max(now.saturating_add(1))
}
