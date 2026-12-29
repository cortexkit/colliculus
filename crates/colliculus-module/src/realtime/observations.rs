use super::StreamInputs;
use colliculus_core::{
    realtime::{RealtimeStore, Record},
    routing::{other_key, report_refusal, served_observation, ReportRefusal, REPORT_WAIT_MS},
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{oneshot, watch, Mutex},
    time::Instant,
};

#[cfg(all(test, feature = "test-fakes"))]
pub(super) mod fake;

/// Keep listening through a caller hangup so a known but untaken grant can be
/// returned. A grant with no readable answer is left to expire at routing.
pub(super) fn take_replacement(
    inputs: &StreamInputs,
    route: AccountForRequest,
    replacement: other_key::Replacement,
    spawn: impl FnOnce(futures_util::future::BoxFuture<'static, ()>),
) -> futures_util::future::BoxFuture<'static, Option<AccountForAnswer>> {
    let routing = inputs.routing.clone();
    let clock = inputs.clock.clone();
    let can_release = replacement.can_release;
    let (result, receive) = oneshot::channel();
    spawn(Box::pin(async move {
        let Some(grant) =
            other_key::replace_live_key(routing.as_ref(), clock.as_ref(), &route, replacement)
                .await
        else {
            return;
        };
        let unused = grant.admission.id.clone();
        let (take, taken) = oneshot::channel();
        if result.send((grant, take)).is_err() || taken.await.is_err() {
            let _ = tokio::time::timeout(
                Duration::from_millis(REPORT_WAIT_MS),
                other_key::release(routing.as_ref(), can_release, &unused),
            )
            .await;
        }
    }));
    Box::pin(async move {
        let (grant, take) = receive.await.ok()?;
        let _ = take.send(());
        Some(grant)
    })
}

/// Once a live setup takes a new admission, its old release belongs to the
/// service even if the caller hangs up before it gets the answer.
pub(super) fn retire_unused(
    inputs: &StreamInputs,
    old: AccountForAnswer,
    can_release: bool,
    until: Instant,
    spawn: impl FnOnce(futures_util::future::BoxFuture<'static, ()>),
) -> futures_util::future::BoxFuture<'static, ()> {
    let routing = inputs.routing.clone();
    let (done, wait) = oneshot::channel();
    spawn(Box::pin(async move {
        let _ = tokio::time::timeout(
            Duration::from_millis(REPORT_WAIT_MS),
            other_key::release(routing.as_ref(), can_release, &old.admission.id),
        )
        .await;
        let _ = done.send(());
    }));
    Box::pin(async move {
        let _ = tokio::time::timeout_at(until, wait).await;
    })
}

/// Owned inputs let tracked cleanup tasks outlive the media answer.
pub(super) struct Observations {
    inputs: Inputs,
    store: RealtimeStore,
}

struct Inputs {
    clock: Arc<dyn colliculus_core::clock::Clock>,
    routing: Arc<dyn crate::peers::RoutingPeer>,
    retry_ms: u64,
}

/// What became of one try to send a report.
enum Sent {
    Taken,
    /// Routing will never take it.
    Refused,
    /// Routing can't tell yet whether we may report, and wants it again after
    /// this many milliseconds.
    Later(u64),
    Lost,
}

/// The start report of one admission, shared by the task that sends it and the
/// release of the same admission. The release takes over a start that routing
/// can't take yet, because the finish must not reach routing first.
#[derive(Clone, Default)]
pub(super) struct StartReport {
    /// Locked for each try, so a release that begins meanwhile waits for its answer.
    kept: Arc<Mutex<Option<Early>>>,
    taken: Arc<watch::Sender<bool>>,
}

impl StartReport {
    async fn take(&self) -> Option<Early> {
        let mut kept = self.kept.lock().await;
        self.taken.send_replace(true);
        kept.take()
    }
}

/// A report that belongs before the finish.
struct Early {
    request: AccountObserveRequest,
    tried: bool,
    /// When routing is asked again, once it said that it can't take the report
    /// yet. From then on the finish waits for it.
    due_ms: Option<u64>,
    settled: bool,
}

impl Early {
    fn new(request: AccountObserveRequest) -> Self {
        Self {
            request,
            tried: false,
            due_ms: None,
            settled: false,
        }
    }
}

pub(super) struct Release {
    /// The record that keeps the release across a restart, if there is one.
    record_id: Option<String>,
    request: AccountObserveRequest,
    early: Vec<Early>,
    valid_until: u64,
    attempted: bool,
    acknowledged: bool,
    complete: bool,
    /// How long to wait before the next round.
    wait_ms: u64,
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

    fn now(&self) -> u64 {
        self.inputs.clock.now_ms()
    }

    pub(super) async fn release_record(&self, record: &Record, start: Option<&StartReport>) {
        let release = self.begin_release(record, start).await;
        self.retry_release(release).await;
    }

    /// Sends the finish once. The caller decides whether to wait for it; retry_release
    /// goes on from there.
    pub(super) async fn begin_release(
        &self,
        record: &Record,
        start: Option<&StartReport>,
    ) -> Release {
        let mut early = Vec::new();
        if let Some(start) = start {
            early.extend(start.take().await);
        }
        if let Some(failure) = &record.admission_failure {
            early.push(Early::new(failure.clone()));
        } else if record.admission_served {
            early.push(Early::new(served_observation(
                &record.admission,
                record.usage.finished_at_ms,
            )));
        }
        let mut release = Release {
            record_id: Some(record.usage.record_id.clone()),
            attempted: record.admission_release_attempted,
            acknowledged: record.admission_released,
            complete: record.admission_released,
            ..self.new_release(&record.admission, early, record.usage.finished_at_ms)
        };
        self.attempt_release(&mut release).await;
        release
    }

    fn new_release(
        &self,
        admission: &AccountForAnswer,
        early: Vec<Early>,
        finished_at_ms: u64,
    ) -> Release {
        Release {
            record_id: None,
            request: Self::request(
                admission,
                ObserveKind::RunFinished,
                "finished",
                finished_at_ms,
            ),
            early,
            valid_until: admission.pin.lease_valid_until_ms,
            attempted: false,
            acknowledged: false,
            complete: false,
            wait_ms: self.inputs.retry_ms,
        }
    }

    pub(super) async fn retry_release(&self, mut release: Release) {
        while !release.complete {
            self.wait(release.valid_until, release.wait_ms).await;
            self.attempt_release(&mut release).await;
        }
    }

    async fn attempt_release(&self, release: &mut Release) {
        if release.complete {
            return;
        }
        release.wait_ms = self.inputs.retry_ms;
        // Every admission owes one finish, including one that ended after expiry.
        if !release.acknowledged && (!release.attempted || self.now() < release.valid_until) {
            if let Some(wait_ms) = self.attempt_early(release).await {
                release.wait_ms = wait_ms;
                return;
            }
            match self
                .attempt(&release.request, release.valid_until, !release.attempted)
                .await
            {
                Sent::Taken | Sent::Refused => release.acknowledged = true,
                Sent::Later(wait_ms) => release.wait_ms = wait_ms,
                Sent::Lost => {}
            }
            release.attempted = true;
        }
        let ended = release.acknowledged || self.now() >= release.valid_until;
        release.complete = match &release.record_id {
            None => ended,
            Some(id) => {
                self.store
                    .mark_admission_release_attempted_at(id, self.now())
                    .is_ok()
                    && ended
                    && self
                        .store
                        .mark_admission_released_at(id, self.now())
                        .is_ok()
            }
        };
    }

    /// Sends what belongs before the finish, in order. Returns how long the finish
    /// has to wait for a report that routing can't take yet. It never waits past
    /// the admission's expiry, nor for a report that merely got no answer: that
    /// one is tried again before the next finish, if there is one.
    async fn attempt_early(&self, release: &mut Release) -> Option<u64> {
        let valid_until = release.valid_until;
        for report in release.early.iter_mut().filter(|report| !report.settled) {
            let now = self.now();
            if now >= valid_until && report.tried {
                continue;
            }
            if let Some(due) = report.due_ms.filter(|due| now < *due && now < valid_until) {
                return Some(due - now);
            }
            let sent = self
                .attempt_supported(&report.request, valid_until, !report.tried)
                .await;
            report.tried = true;
            let wait_ms = match sent {
                Sent::Taken | Sent::Refused => {
                    report.settled = true;
                    continue;
                }
                Sent::Later(wait_ms) => wait_ms,
                Sent::Lost if report.due_ms.is_some() => self.inputs.retry_ms,
                Sent::Lost => continue,
            };
            let now = self.now();
            report.due_ms = Some(now.saturating_add(wait_ms));
            if now < valid_until {
                return Some(wait_ms);
            }
        }
        None
    }

    /// Releases an admission that no record names.
    pub(super) async fn release(
        &self,
        admission: &AccountForAnswer,
        failure: Option<AccountObserveRequest>,
    ) {
        let early = failure.map(Early::new).into_iter().collect();
        let mut release = self.new_release(admission, early, self.now());
        self.attempt_release(&mut release).await;
        self.retry_release(release).await;
    }

    /// Runs until routing took the start, the admission can no longer start, or
    /// the release takes the report over.
    pub(super) async fn start(&self, record: &Record, report: StartReport) {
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
        let mut taken = report.taken.subscribe();
        while self.now() < valid_until {
            let wait_ms = {
                let mut kept = report.kept.lock().await;
                if *taken.borrow() {
                    return;
                }
                match self.attempt(&request, valid_until, false).await {
                    Sent::Taken | Sent::Refused => {
                        *kept = None;
                        return;
                    }
                    Sent::Later(wait_ms) => {
                        *kept = Some(Early {
                            tried: true,
                            due_ms: Some(self.now().saturating_add(wait_ms)),
                            ..Early::new(request.clone())
                        });
                        wait_ms
                    }
                    Sent::Lost => self.inputs.retry_ms,
                }
            };
            tokio::select! {
                biased;
                _ = taken.wait_for(|taken| *taken) => return,
                _ = self.wait(valid_until, wait_ms) => {},
            }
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

    async fn send(&self, request: &AccountObserveRequest) -> Sent {
        match self.inputs.routing.account_observe(request.clone()).await {
            Ok(_) => Sent::Taken,
            Err(refusal) => match report_refusal(&refusal) {
                ReportRefusal::Later(wait_ms) => {
                    Sent::Later(wait_ms.unwrap_or(self.inputs.retry_ms))
                }
                ReportRefusal::Final => Sent::Refused,
                ReportRefusal::Unclear => Sent::Lost,
            },
        }
    }

    async fn attempt(&self, request: &AccountObserveRequest, valid_until: u64, owed: bool) -> Sent {
        let Some(timeout_ms) = self.attempt_timeout_ms(valid_until, owed) else {
            return Sent::Lost;
        };
        tokio::time::timeout(Duration::from_millis(timeout_ms), self.send(request))
            .await
            .unwrap_or(Sent::Lost)
    }

    /// Sends a verdict on the admission when routing supports it. Routing's
    /// describe may not have arrived yet, for example on a recovery that ran
    /// before routing started, so it is asked for first: the report must not be
    /// skipped only because the describe was missing. Both share one bounded
    /// attempt, so a routing that never answers costs no more time than the
    /// report alone did.
    async fn attempt_supported(
        &self,
        request: &AccountObserveRequest,
        valid_until: u64,
        owed: bool,
    ) -> Sent {
        if request.kind == ObserveKind::AdmissionStarted {
            return self.attempt(request, valid_until, owed).await;
        }
        let Some(timeout_ms) = self.attempt_timeout_ms(valid_until, owed) else {
            return Sent::Lost;
        };
        let routing = &self.inputs.routing;
        tokio::time::timeout(Duration::from_millis(timeout_ms), async {
            let groups = routing.capability_groups().await;
            let supported = if request.kind == ObserveKind::Attempt {
                routing.supports_account_observe_success()
            } else {
                groups.is_some_and(|groups| {
                    crate::attempt::outcome::supports_account_failure(&groups, &request.kind)
                })
            };
            if supported {
                self.send(request).await
            } else {
                Sent::Lost
            }
        })
        .await
        .unwrap_or(Sent::Lost)
    }

    /// The time one attempt may take, or `None` when the admission has expired
    /// and this report has had its one owed attempt.
    fn attempt_timeout_ms(&self, valid_until: u64, owed: bool) -> Option<u64> {
        let remaining = valid_until.saturating_sub(self.now());
        if remaining == 0 && !owed {
            return None;
        }
        Some(if remaining == 0 {
            self.inputs.retry_ms
        } else {
            remaining.min(self.inputs.retry_ms)
        })
    }

    async fn wait(&self, valid_until: u64, wait_ms: u64) {
        let remaining = valid_until.saturating_sub(self.now());
        // A failed marker write still needs backoff after expiry.
        let delay = if remaining == 0 {
            self.inputs.retry_ms
        } else {
            remaining.min(wait_ms)
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
}
