use super::{
    report_refusal, ObserveDelivery as AccountObserveAnswer, ReportRefusal, RoutingService,
};
use crate::{
    clock::Clock,
    store::{Migration, Store},
};
use async_trait::async_trait;
use cortexkit_role_media::errors::{
    routing_refusal_class, Failure, Refusal, RefusalClass, RefusalDetail,
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest, AccountMode, ExpectedPin},
    engine_measurements::{EngineEvalRequest, EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, RwLock};

pub(super) const MIGRATIONS: &[Migration] = &[Migration {
    module: "routing",
    version: 1,
    sql: include_str!("schema.sql"),
}];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionState {
    Missing,
    Queued,
    Running,
    Terminal,
}

/// The job owner performs terminal transitions, including stopping a running attempt.
/// Routing never writes job or usage tables, so their finalization rules remain intact.
#[async_trait]
pub trait AdmissionWork: Send + Sync {
    async fn admission_state(&self, job_id: &str) -> Result<AdmissionState, Refusal>;
    async fn fail_admission(&self, job_id: &str, failure: Failure) -> Result<(), Refusal>;
}

#[derive(Clone, Serialize, Deserialize)]
struct Admission {
    request: AccountForRequest,
    answer: AccountForAnswer,
    answered_at_ms: u64,
    renew_at_ms: Option<u64>,
    renewal_retry_at_ms: Option<u64>,
    renewal_counter: u64,
    last_routing_code: Option<String>,
    started: bool,
    admission_started_answered: bool,
    start_answer: Option<AccountObserveAnswer>,
    run_finished_answered: bool,
    finish_answer: Option<AccountObserveAnswer>,
    finish: Option<AccountObserveRequest>,
    finish_attempted: bool,
    finish_due_ms: Option<u64>,
    lapsed: bool,
    #[serde(default)]
    served_at_ms: Option<u64>,
    /// Reports that routing can't take yet, in the order they happened. The
    /// finish waits for them while the pin is valid.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    waiting: Vec<WaitingReport>,
    /// When the first of them is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    waiting_due_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
struct WaitingReport {
    request: AccountObserveRequest,
    /// A report behind another one may not have been sent at all.
    tried: bool,
}

impl Admission {
    fn validity(&self) -> u64 {
        if self.started {
            self.answer.pin.lease_valid_until_ms
        } else {
            self.answer.pin.admission_valid_until_ms
        }
    }
    fn released(&self) -> bool {
        self.finish.is_some()
    }
    /// Routing still has to hear that the run finished. Once the pin has
    /// expired and the last attempt went unanswered, nothing more is sent.
    fn finish_owed(&self, now_ms: u64) -> bool {
        !self.released()
            || (!self.run_finished_answered
                && (self.finish_due_ms.is_some() || now_ms < self.validity()))
    }
    fn schedule(&mut self) {
        let validity = self.validity();
        if let Some(retry) = self.renewal_retry_at_ms {
            self.renew_at_ms = (retry < validity).then_some(retry);
            return;
        }
        // Starting an attempt changes which validity applies, not when the
        // routing answer arrived; it must not postpone the renewal midpoint.
        let now = self.answered_at_ms;
        // A one-millisecond remainder cannot be split into a future renewal.
        // Leave its lapse armed rather than spinning at the same clock tick.
        self.renew_at_ms = (validity.saturating_sub(now) > 1).then(|| now + (validity - now) / 2);
    }
    fn lapse_failure(&self) -> Failure {
        if let Some(code) = &self.last_routing_code {
            Failure::new(
                "routing_refused".into(),
                routing_refusal_class(code),
                "routing admission expired after a refusal".into(),
            )
            .with_detail([("routing_code".into(), code.clone())].into())
        } else {
            Failure::new(
                "admission_lapsed".into(),
                RefusalClass::Transient,
                "routing admission expired without a renewal answer".into(),
            )
        }
    }
}

/// A durable admission coordinator. Each operation holds a lifecycle read lease;
/// shutdown takes the write lease, joining in-flight calls without detached tasks.
/// Bind the job owner weakly after constructing Jobs, which itself holds routing.
pub struct Routing {
    store: Arc<Mutex<Store>>,
    clock: Arc<dyn Clock>,
    peer: Arc<dyn RoutingService>,
    work: OnceLock<Weak<dyn AdmissionWork>>,
    renewal_retry_ms: u64,
    gate: AsyncMutex<()>,
    lifecycle: RwLock<bool>,
}

impl Routing {
    pub fn new(
        store: Arc<Mutex<Store>>,
        clock: Arc<dyn Clock>,
        peer: Arc<dyn RoutingService>,
        renewal_retry_ms: u64,
    ) -> Self {
        Self {
            store,
            clock,
            peer,
            work: OnceLock::new(),
            renewal_retry_ms: renewal_retry_ms.max(1),
            gate: AsyncMutex::new(()),
            lifecycle: RwLock::new(false),
        }
    }

    pub fn bind_work(&self, work: Weak<dyn AdmissionWork>) -> Result<(), Refusal> {
        self.work.set(work).map_err(|_| storage())
    }

    fn lease(&self) -> Result<tokio::sync::RwLockReadGuard<'_, bool>, Refusal> {
        // A queued shutdown writer must not block a new RPC from Jobs while an
        // existing callback waits for Jobs' gate. Refuse that RPC so Jobs can exit.
        self.lifecycle.try_read().map_err(|_| unavailable())
    }

    fn work(&self) -> Result<Arc<dyn AdmissionWork>, Refusal> {
        self.work.get().and_then(Weak::upgrade).ok_or_else(storage)
    }

    fn rows(&self) -> Result<Vec<Admission>, Refusal> {
        let store = self.store.lock().map_err(|_| storage())?;
        let mut statement = store
            .connection()
            .prepare("SELECT state FROM routing_admissions ORDER BY admission_id")
            .map_err(|_| storage())?;
        let values = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|_| storage())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| storage())?;
        values
            .into_iter()
            .map(|value| serde_json::from_str(&value).map_err(|_| storage()))
            .collect()
    }

    fn insert(&self, admission: &Admission) -> Result<(), Refusal> {
        self.store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .execute(
                "INSERT INTO routing_admissions(admission_id,job_id,state) VALUES (?1,?2,?3)",
                params![
                    admission.request.admission_id,
                    admission.request.conversation_key,
                    serde_json::to_string(admission).map_err(|_| storage())?
                ],
            )
            .map_err(|_| storage())?;
        Ok(())
    }

    /// Only updates: a reply that arrives after the job was deleted must not
    /// bring its admission back.
    fn save(&self, admission: &Admission) -> Result<(), Refusal> {
        self.store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .execute(
                "UPDATE routing_admissions SET state=?2 WHERE admission_id=?1",
                params![
                    admission.request.admission_id,
                    serde_json::to_string(admission).map_err(|_| storage())?
                ],
            )
            .map_err(|_| storage())?;
        Ok(())
    }

    /// Read the latest admitted account before a vault read and again before vendor send.
    /// A lapse never obtains another admission using the caller's now-stale decision.
    pub async fn live_admission(&self, job_id: &str) -> Result<AccountForAnswer, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Err(unavailable());
        }
        let _gate = self.gate.lock().await;
        let row = self
            .rows()?
            .into_iter()
            .find(|row| row.request.conversation_key == job_id)
            .ok_or_else(|| refusal("admission_lapsed", RefusalClass::Transient))?;
        if row.lapsed || row.released() || self.clock.now_ms() >= row.validity() {
            let failure = row.lapse_failure();
            let mut detail = RefusalDetail::new(failure.class);
            if let Some(members) = failure.detail {
                detail
                    .members
                    .extend(members.into_iter().map(|(key, value)| (key, value.into())));
            }
            return Err(Refusal::new(failure.code, failure.message, detail));
        }
        Ok(row.answer)
    }

    async fn call_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        tokio::time::timeout(
            Duration::from_millis(self.renewal_retry_ms),
            self.peer.account_for(request),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()))
        .map_err(|mut error| {
            if error.code == "routing_refused" {
                if let Some(until) = ["until_ms", "reset_at_ms"].iter().find_map(|key| {
                    error
                        .detail
                        .members
                        .get(*key)
                        .and_then(|value| value.as_u64())
                }) {
                    error.detail.retry_after_ms = Some(until.saturating_sub(self.clock.now_ms()));
                }
            }
            error
        })
    }

    async fn call_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        tokio::time::timeout(
            Duration::from_millis(self.renewal_retry_ms),
            self.peer.account_observe(request),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()))
    }

    fn release(&self, row: &mut Admission, now: u64) -> Result<(), Refusal> {
        if row.finish.is_none() {
            row.finish = Some(
                AccountObserveRequest::new(
                    format!("{}/finished", row.request.admission_id),
                    ObserveKind::RunFinished,
                )
                .with_admission_id(&row.request.admission_id)
                .with_observed_at_ms(now),
            );
            row.finish_due_ms = Some(now);
            row.renew_at_ms = None;
            self.save(row)?;
        }
        Ok(())
    }

    async fn deliver_finish(&self, row: &mut Admission, now: u64) -> Result<(), Refusal> {
        // The first release is sent even at lapse; only retries stop at pin expiry.
        if row.finish_attempted && now >= row.validity() {
            row.finish_due_ms = None;
            return self.save(row);
        }
        self.send_finish(row).await.map(drop)
    }

    /// Sends what belongs before the finish, then the finish itself. The outer
    /// error is a storage failure; the inner one means that routing has not
    /// taken the finish.
    async fn send_finish(
        &self,
        row: &mut Admission,
    ) -> Result<Result<AccountObserveAnswer, Refusal>, Refusal> {
        if self.send_waiting(row).await? {
            self.observe_served(row).await;
        }
        if let Some(due) = row
            .waiting_due_ms
            .filter(|_| self.clock.now_ms() < row.validity())
        {
            row.finish_due_ms = Some(due.min(row.validity()));
            self.save(row)?;
            return Ok(Err(unavailable()));
        }
        row.finish_attempted = true;
        row.finish_due_ms = self.retry_due(row, None);
        self.save(row)?;
        let answer = self
            .call_observe(row.finish.clone().ok_or_else(storage)?)
            .await;
        match &answer {
            Ok(answer) => {
                row.run_finished_answered = true;
                row.finish_answer = Some(answer.clone());
                row.finish_due_ms = None;
                self.save(row)?;
            }
            Err(error) => {
                if let ReportRefusal::Later(Some(wait)) = report_refusal(error) {
                    row.finish_due_ms = self.retry_due(row, Some(wait));
                    self.save(row)?;
                }
            }
        }
        Ok(answer)
    }

    fn retry_due(&self, row: &Admission, wait: Option<u64>) -> Option<u64> {
        self.clock
            .now_ms()
            .checked_add(wait.unwrap_or(self.renewal_retry_ms))
            .filter(|due| *due < row.validity())
    }

    /// Sends the waiting reports in their order, each under its own event id.
    /// True when none is left. After the pin expired, one that was never sent
    /// gets its one try and the others are dropped.
    async fn send_waiting(&self, row: &mut Admission) -> Result<bool, Refusal> {
        while let Some(report) = row.waiting.first().cloned() {
            let now = self.clock.now_ms();
            let expired = now >= row.validity();
            if !expired && row.waiting_due_ms.is_some_and(|due| now < due) {
                return Ok(false);
            }
            if !(expired && report.tried) {
                let started = report.request.kind == ObserveKind::AdmissionStarted;
                match self.call_observe(report.request).await {
                    Ok(answer) if started => {
                        row.admission_started_answered = true;
                        row.start_answer = Some(answer);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        let again = match report_refusal(&error) {
                            ReportRefusal::Later(wait) => Some(wait),
                            ReportRefusal::Unclear => Some(None),
                            ReportRefusal::Final => None,
                        };
                        let valid = self.clock.now_ms() < row.validity();
                        if let Some(wait) = again.filter(|_| valid) {
                            row.waiting[0].tried = true;
                            row.waiting_due_ms = Some(self.report_due(wait));
                            self.save(row)?;
                            return Ok(false);
                        }
                    }
                }
            }
            row.waiting.remove(0);
            row.waiting_due_ms = None;
            self.save(row)?;
        }
        Ok(true)
    }

    fn report_due(&self, wait: Option<u64>) -> u64 {
        self.clock
            .now_ms()
            .saturating_add(wait.unwrap_or(self.renewal_retry_ms))
    }

    /// Sends a report that belongs before the finish. One that routing can't take
    /// yet is kept with the admission and sent again by its timer, so the caller
    /// goes on at once and nothing is lost over a restart.
    async fn send_report(
        &self,
        row: &mut Admission,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        let kept = AccountObserveAnswer::Published { duplicate: false };
        if !row.waiting.is_empty() {
            row.waiting.push(WaitingReport {
                request,
                tried: false,
            });
            self.save(row)?;
            self.send_waiting(row).await?;
            return Ok(kept);
        }
        let answer = self.call_observe(request.clone()).await;
        if let Err(error) = &answer {
            if let ReportRefusal::Later(wait) = report_refusal(error) {
                if !row.finish_attempted && self.clock.now_ms() < row.validity() {
                    row.waiting.push(WaitingReport {
                        request,
                        tried: true,
                    });
                    row.waiting_due_ms = Some(self.report_due(wait));
                    self.save(row)?;
                    return Ok(kept);
                }
            }
        }
        answer
    }

    /// Tells routing that the job was served. If routing can't take that yet, it
    /// joins the waiting reports, and the finish waits for it too.
    async fn observe_served(&self, row: &mut Admission) {
        let Some(at) = row.served_at_ms else {
            return;
        };
        let served = super::served_observation(&row.answer, at);
        // Routing's describe may not have arrived yet, for example when this
        // module finished its own recovery before routing started. Ask for it
        // before the support check, so a served report is never skipped only
        // because the describe was missing. The describe and the report share
        // one bounded attempt, so a routing that never answers costs no more
        // time than the report alone did.
        let refused = tokio::time::timeout(Duration::from_millis(self.renewal_retry_ms), async {
            self.peer.capability_groups().await;
            if !self.peer.supports_account_observe_success() {
                return None;
            }
            // The success and finish share durable admission state. A lost
            // answer may replay the fact, but never changes its event id.
            self.call_observe(served.clone()).await.err()
        })
        .await
        .ok()
        .flatten();
        if let Some(ReportRefusal::Later(wait)) = refused.as_ref().map(report_refusal) {
            row.served_at_ms = None;
            row.waiting.push(WaitingReport {
                request: served,
                tried: true,
            });
            row.waiting_due_ms = Some(self.report_due(wait));
        }
    }

    async fn renew(&self, row: &mut Admission, now: u64) -> Result<(), Refusal> {
        row.renewal_counter = row.renewal_counter.checked_add(1).ok_or_else(storage)?;
        let mut request = row.request.clone();
        request.mode = Some(AccountMode::Renew);
        request.decision_id = None;
        request.expected_pin = Some(ExpectedPin {
            id: row.answer.pin.id.clone(),
            generation: row.answer.pin.generation,
        });
        request.admission_id =
            format!("{}/renew/{}", row.request.admission_id, row.renewal_counter);
        // Persist the counter before sending so recovery cannot reuse it with another pin.
        row.renew_at_ms = now
            .checked_add(self.renewal_retry_ms)
            .filter(|due| *due < row.validity());
        row.renewal_retry_at_ms = now.checked_add(self.renewal_retry_ms);
        self.save(row)?;
        match self.call_for(request).await {
            Ok(mut answer) if self.clock.now_ms() < row.validity() => {
                answer.admission.id = row.request.admission_id.clone();
                row.answer = answer;
                row.last_routing_code = None;
                row.answered_at_ms = self.clock.now_ms();
                row.renewal_retry_at_ms = None;
                row.schedule();
            }
            Ok(_) => row.renew_at_ms = None,
            Err(error) => {
                if let Some(code) = error
                    .detail
                    .members
                    .get("routing_code")
                    .and_then(|v| v.as_str())
                {
                    row.last_routing_code = Some(code.into());
                }
                let now = self.clock.now_ms();
                let retry = ["until_ms", "reset_at_ms"]
                    .iter()
                    .find_map(|key| error.detail.members.get(*key).and_then(|v| v.as_u64()))
                    .unwrap_or_else(|| now.saturating_add(self.renewal_retry_ms));
                // A stale hint cannot cause an infinite loop at an unchanged clock.
                let retry = if retry <= now {
                    now.saturating_add(self.renewal_retry_ms)
                } else {
                    retry
                };
                row.renew_at_ms = (retry < row.validity()).then_some(retry);
                row.renewal_retry_at_ms = Some(retry);
            }
        }
        self.save(row)
    }

    async fn reconcile(&self, startup: bool) -> Result<(), Refusal> {
        let work = self.work()?;
        for row in self.rows()? {
            if row.released() {
                continue;
            }
            // Jobs may await routing while accepting work. Never hold the
            // coordinator mutex while calling into the job owner.
            let state = work.admission_state(&row.request.conversation_key).await?;
            let _gate = self.gate.lock().await;
            let Some(mut row) = self
                .rows()?
                .into_iter()
                .find(|current| current.request.admission_id == row.request.admission_id)
            else {
                // Deleted with its job, so another caller already released it.
                continue;
            };
            if row.released() {
                continue;
            }
            if state == AdmissionState::Terminal || (startup && state == AdmissionState::Missing) {
                self.release(&mut row, self.clock.now_ms())?;
            }
        }
        Ok(())
    }

    fn timer(&self) -> Result<Option<(u64, u8, String)>, Refusal> {
        Ok(self
            .rows()?
            .into_iter()
            .flat_map(|row| {
                let id = row.request.admission_id.clone();
                if row.released() {
                    vec![row.finish_due_ms.map(|due| (due, 2, id))]
                } else {
                    vec![
                        Some((row.validity(), 0, id.clone())),
                        row.renew_at_ms.map(|due| (due, 1, id.clone())),
                        row.waiting_due_ms.map(|due| (due, 3, id)),
                    ]
                }
            })
            .flatten()
            .min())
    }

    async fn fire(&self, now: u64) -> Result<bool, Refusal> {
        let gate = self.gate.lock().await;
        let Some((_, kind, id)) = self.timer()?.filter(|(due, _, _)| *due <= now) else {
            return Ok(false);
        };
        let mut row = self
            .rows()?
            .into_iter()
            .find(|row| row.request.admission_id == id)
            .ok_or_else(storage)?;
        // Downtime can leave an old renewal timer ahead of an already expired
        // pin. Expiry wins: renewing now would revive work using a stale decision.
        let kind = if !row.released() && now >= row.validity() {
            0
        } else {
            kind
        };
        match kind {
            0 => {
                // Mark the lapse first; a crash before the terminal transition repeats
                // that idempotent transition, never a fresh account allocation.
                row.lapsed = true;
                row.renew_at_ms = None;
                self.save(&row)?;
                let work = self.work()?;
                // The lifecycle lease still lets shutdown wait for this callback.
                // Release the coordinator mutex before Jobs, which may await routing.
                drop(gate);
                if matches!(
                    work.admission_state(&row.request.conversation_key).await?,
                    AdmissionState::Queued | AdmissionState::Running
                ) {
                    work.fail_admission(&row.request.conversation_key, row.lapse_failure())
                        .await?;
                }
                let _gate = self.gate.lock().await;
                let current = self
                    .rows()?
                    .into_iter()
                    .find(|current| current.request.admission_id == row.request.admission_id);
                let Some(current) = current else {
                    return Ok(true);
                };
                row = current;
                // Another lapse callback or the completing attempt may already
                // have released the admission while the job transition ran.
                if row.released() {
                    return Ok(true);
                }
                self.release(&mut row, now)?;
                self.deliver_finish(&mut row, now).await?;
            }
            1 => self.renew(&mut row, now).await?,
            3 => {
                self.send_waiting(&mut row).await?;
            }
            _ => self.deliver_finish(&mut row, now).await?,
        }
        Ok(true)
    }
}

#[async_trait]
impl RoutingService for Routing {
    fn supports_account_observe_success(&self) -> bool {
        self.peer.supports_account_observe_success()
    }

    async fn capability_groups(&self) -> Option<Vec<String>> {
        self.peer.capability_groups().await
    }

    async fn mark_served(&self, admission_id: &str) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Err(unavailable());
        }
        let _gate = self.gate.lock().await;
        let mut row = self
            .rows()?
            .into_iter()
            .find(|row| row.request.admission_id == admission_id)
            .ok_or_else(storage)?;
        row.served_at_ms.get_or_insert_with(|| self.clock.now_ms());
        self.save(&row)
    }

    async fn engine_report(
        &self,
        request: EngineReportRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.peer.engine_report(request).await
    }

    async fn engine_eval(
        &self,
        request: EngineEvalRequest,
    ) -> Result<EngineMeasurementAnswer, Refusal> {
        self.peer.engine_eval(request).await
    }

    async fn live_admission(&self, job_id: &str) -> Result<AccountForAnswer, Refusal> {
        Routing::live_admission(self, job_id).await
    }
    async fn account_for(
        &self,
        mut request: AccountForRequest,
    ) -> Result<AccountForAnswer, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Err(unavailable());
        }
        let _gate = self.gate.lock().await;
        if request.mode() != AccountMode::Admit {
            return Err(refusal("invalid_params", RefusalClass::Permanent));
        }
        request.hold_wait_max_s = Some(0);
        if let Some(row) = self
            .rows()?
            .into_iter()
            .find(|row| row.request.admission_id == request.admission_id)
        {
            if !row.request.same_body(&request)
                || row.released()
                || row.lapsed
                || self.clock.now_ms() >= row.validity()
            {
                return Err(refusal("admission_lapsed", RefusalClass::Permanent));
            }
            return Ok(row.answer);
        }
        let answer = self.call_for(request.clone()).await?;
        let mut row = Admission {
            request,
            answer: answer.clone(),
            answered_at_ms: self.clock.now_ms(),
            renew_at_ms: None,
            renewal_retry_at_ms: None,
            renewal_counter: 0,
            last_routing_code: None,
            started: false,
            admission_started_answered: false,
            start_answer: None,
            run_finished_answered: false,
            finish_answer: None,
            finish: None,
            finish_attempted: false,
            finish_due_ms: None,
            lapsed: false,
            served_at_ms: None,
            waiting: Vec::new(),
            waiting_due_ms: None,
        };
        row.schedule();
        self.insert(&row)?;
        Ok(answer)
    }

    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Err(unavailable());
        }
        let _gate = self.gate.lock().await;
        let mut row = self
            .rows()?
            .into_iter()
            .find(|row| request.admission_id.as_ref() == Some(&row.request.admission_id))
            .ok_or_else(storage)?;
        if request.kind == ObserveKind::RunFinished {
            if row.run_finished_answered {
                return row.finish_answer.ok_or_else(storage);
            }
            if row.finish_attempted
                && row
                    .finish_due_ms
                    .is_none_or(|due| due > self.clock.now_ms())
            {
                return Err(unavailable());
            }
            if row.finish_attempted && self.clock.now_ms() >= row.validity() {
                row.finish_due_ms = None;
                self.save(&row)?;
                return Err(unavailable());
            }
            if row.finish.is_none() {
                row.finish = Some(request);
                row.renew_at_ms = None;
            }
            // A crash before the send leaves the finish to the timer.
            row.finish_due_ms = Some(self.clock.now_ms());
            self.save(&row)?;
            return self.send_finish(&mut row).await?;
        }
        if request.kind == ObserveKind::AdmissionStarted {
            if row.started {
                return row.start_answer.ok_or_else(unavailable);
            }
            if row.released() || row.lapsed || self.clock.now_ms() >= row.validity() {
                return Err(refusal("admission_lapsed", RefusalClass::Transient));
            }
            row.started = true;
            row.schedule();
            self.save(&row)?;
            let answer = self.send_report(&mut row, request).await;
            if row.waiting.is_empty() {
                row.admission_started_answered = answer.is_ok();
                row.start_answer = answer.as_ref().ok().cloned();
                self.save(&row)?;
            }
            return answer;
        }
        self.send_report(&mut row, request).await
    }

    async fn startup(&self) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Ok(());
        }
        self.reconcile(true).await?;
        while self.fire(self.clock.now_ms()).await? {}
        Ok(())
    }
    async fn settle(&self) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Ok(());
        }
        self.reconcile(false).await?;
        while self.fire(self.clock.now_ms()).await? {}
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Ok(None);
        }
        let _gate = self.gate.lock().await;
        Ok(self.timer()?.map(|(due, _, _)| due))
    }
    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if !*stopped && now_ms <= self.clock.now_ms() {
            self.reconcile(false).await?;
            self.fire(now_ms).await?;
        }
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        *self.lifecycle.write().await = true;
        Ok(())
    }
}

/// Whether routing still has to hear that the job finished.
pub(crate) fn job_finish_owed(
    tx: &Transaction<'_>,
    job_id: &str,
    now_ms: u64,
) -> Result<bool, Refusal> {
    let state: Option<String> = tx
        .prepare_cached("SELECT state FROM routing_admissions WHERE job_id=?1")
        .and_then(|mut statement| statement.query_row([job_id], |row| row.get(0)).optional())
        .map_err(|_| storage())?;
    // An unreadable admission says nothing about its report, so it stays.
    Ok(state.is_some_and(|state| {
        serde_json::from_str::<Admission>(&state)
            .map_or(true, |admission| admission.finish_owed(now_ms))
    }))
}

pub(crate) fn forget_job(tx: &Transaction<'_>, job_id: &str) -> Result<(), Refusal> {
    tx.prepare_cached("DELETE FROM routing_admissions WHERE job_id=?1")
        .and_then(|mut statement| statement.execute([job_id]))
        .map(|_| ())
        .map_err(|_| storage())
}

/// A submit that is refused after routing admitted it leaves an admission
/// without a job. Delete those too once their release is settled.
pub(crate) fn forget_jobless(
    tx: &Transaction<'_>,
    now_ms: u64,
    cutoff_ms: i64,
) -> Result<(), Refusal> {
    let states = tx
        .prepare(
            "SELECT state FROM routing_admissions
             WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE id=routing_admissions.job_id)",
        )
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|_| storage())?;
    for state in states {
        let Ok(admission) = serde_json::from_str::<Admission>(&state) else {
            continue;
        };
        let old = i64::try_from(admission.answered_at_ms).is_ok_and(|at| at <= cutoff_ms);
        if old && !admission.finish_owed(now_ms) {
            forget_job(tx, &admission.request.conversation_key)?;
        }
    }
    Ok(())
}

fn refusal(code: &str, class: RefusalClass) -> Refusal {
    Refusal::new(
        code.into(),
        "routing admission unavailable".into(),
        RefusalDetail::new(class),
    )
}
fn storage() -> Refusal {
    refusal("internal_error", RefusalClass::Permanent)
}
fn unavailable() -> Refusal {
    Refusal::new(
        "routing_unavailable".into(),
        "routing peer did not answer".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}
