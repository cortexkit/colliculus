use super::StreamInputs;
use colliculus_core::realtime::{RealtimeStore, Record};
use cortexkit_role_routing::{
    account::AccountForAnswer,
    observe::{AccountObserveRequest, ObserveKind},
};
use std::time::Duration;

#[cfg(all(test, feature = "test-fakes"))]
pub(super) mod fake;

/// Owned inputs let tracked cleanup tasks outlive the media answer.
pub(super) struct Observations {
    inputs: Inputs,
    store: RealtimeStore,
}

struct Inputs {
    clock: std::sync::Arc<dyn colliculus_core::clock::Clock>,
    routing: std::sync::Arc<dyn crate::peers::RoutingPeer>,
    retry_ms: u64,
}

pub(super) struct Release {
    record_id: String,
    request: AccountObserveRequest,
    served: Option<AccountObserveRequest>,
    valid_until: u64,
    attempted: bool,
    acknowledged: bool,
    complete: bool,
    released: Option<tokio::sync::watch::Sender<bool>>,
}

impl Observations {
    pub(super) fn new(inputs: &StreamInputs) -> Self {
        Self {
            inputs: Inputs {
                clock: inputs.clock.clone(),
                routing: inputs.routing.clone(),
                retry_ms: inputs.config.renewal_retry_ms.max(1),
            },
            store: RealtimeStore::new(inputs.store.clone()),
        }
    }

    pub(super) async fn release_record(
        &self,
        record: &Record,
        released: Option<tokio::sync::watch::Sender<bool>>,
    ) {
        let release = self.begin_release(record, released).await;
        self.retry_release(release).await;
    }

    /// Recovery attempts one bounded finish before admitting callers; retries run in background.
    pub(super) async fn begin_release(
        &self,
        record: &Record,
        released: Option<tokio::sync::watch::Sender<bool>>,
    ) -> Release {
        let mut release = Release {
            record_id: record.usage.record_id.clone(),
            request: Self::request(
                &record.admission,
                ObserveKind::RunFinished,
                "finished",
                record.usage.finished_at_ms,
            ),
            served: record.admission_served.then(|| {
                colliculus_core::routing::served_observation(
                    &record.admission,
                    record.usage.finished_at_ms,
                )
            }),
            valid_until: record.admission.pin.lease_valid_until_ms,
            attempted: record.admission_release_attempted,
            acknowledged: record.admission_released,
            complete: record.admission_released,
            released,
        };
        self.attempt_release(&mut release).await;
        release
    }

    pub(super) async fn retry_release(&self, mut release: Release) {
        while !release.complete {
            self.wait(release.valid_until).await;
            self.attempt_release(&mut release).await;
        }
    }

    async fn attempt_release(&self, release: &mut Release) {
        if release.complete {
            return;
        }
        // Every admission owes one finish, including one that ended after expiry.
        if !release.acknowledged
            && (!release.attempted || self.inputs.clock.now_ms() < release.valid_until)
        {
            if self.inputs.routing.supports_account_observe_success() {
                if let Some(served) = &release.served {
                    // Success is a verdict for this admission, not telemetry.
                    // Its bounded attempt precedes every finish, even on retry.
                    self.attempt(served, release.valid_until, !release.attempted)
                        .await;
                }
            }
            release.acknowledged = self
                .attempt(&release.request, release.valid_until, !release.attempted)
                .await;
            release.attempted = true;
        }
        if release.acknowledged || self.inputs.clock.now_ms() >= release.valid_until {
            if let Some(released) = &release.released {
                released.send_replace(true);
            }
        }
        release.complete = self
            .store
            .mark_admission_release_attempted(&release.record_id)
            .is_ok()
            && (release.acknowledged || self.inputs.clock.now_ms() >= release.valid_until)
            && self
                .store
                .mark_admission_released(&release.record_id)
                .is_ok();
    }

    pub(super) async fn release(&self, admission: &AccountForAnswer) {
        let request = Self::request(
            admission,
            ObserveKind::RunFinished,
            "finished",
            self.inputs.clock.now_ms(),
        );
        let valid_until = admission.pin.lease_valid_until_ms;
        let mut attempted = false;
        while !attempted || self.inputs.clock.now_ms() < valid_until {
            if self.attempt(&request, valid_until, !attempted).await {
                return;
            }
            attempted = true;
            if self.inputs.clock.now_ms() >= valid_until {
                return;
            }
            self.wait(valid_until).await;
        }
    }

    pub(super) async fn start(
        &self,
        record: &Record,
        mut released: tokio::sync::watch::Receiver<bool>,
    ) {
        // Stop start retries when finish is acknowledged, including a pending attempt.
        tokio::select! {
            biased;
            _ = released.changed() => {},
            _ = self.start_until_expiry(record) => {},
        }
    }

    async fn start_until_expiry(&self, record: &Record) {
        let request = Self::request(
            &record.admission,
            ObserveKind::AdmissionStarted,
            "started",
            record.usage.started_at_ms,
        )
        .with_run_id(
            // Every realtime record is a stream or a call; the admission id is
            // only a fallback so a malformed record can't panic the reporter.
            record
                .usage
                .stream_id
                .as_deref()
                .or(record.usage.call_id.as_deref())
                .unwrap_or(&record.admission.admission.id),
        );
        let valid_until = record.admission.pin.admission_valid_until_ms;
        while self.inputs.clock.now_ms() < valid_until {
            if self.attempt(&request, valid_until, false).await {
                return;
            }
            self.wait(valid_until).await;
        }
    }

    fn request(
        admission: &AccountForAnswer,
        kind: ObserveKind,
        suffix: &str,
        observed_at_ms: u64,
    ) -> AccountObserveRequest {
        AccountObserveRequest::new(format!("{}/{suffix}", admission.admission.id), kind)
            .with_admission_id(&admission.admission.id)
            .with_observed_at_ms(observed_at_ms)
    }

    async fn attempt(
        &self,
        request: &AccountObserveRequest,
        valid_until: u64,
        first_finish: bool,
    ) -> bool {
        let remaining = valid_until.saturating_sub(self.inputs.clock.now_ms());
        if remaining == 0 && !first_finish {
            return false;
        }
        let timeout_ms = if remaining == 0 {
            self.inputs.retry_ms
        } else {
            remaining.min(self.inputs.retry_ms)
        };
        matches!(
            tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                self.inputs.routing.account_observe(request.clone()),
            )
            .await,
            Ok(Ok(_))
        )
    }

    async fn wait(&self, valid_until: u64) {
        let remaining = valid_until.saturating_sub(self.inputs.clock.now_ms());
        // A failed marker write still needs backoff after expiry.
        let delay = if remaining == 0 {
            self.inputs.retry_ms
        } else {
            remaining.min(self.inputs.retry_ms)
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
}
