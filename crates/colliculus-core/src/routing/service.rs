use super::{
    check_renewal,
    other_key::{self, Replacement},
    report_refusal, ObserveDelivery as AccountObserveAnswer, ReportRefusal, RoutingService,
    ADMISSION_ANSWER, LATE_REPORTS_MS, REPORT_WAIT_MS,
};
use crate::{
    clock::Clock,
    store::{read_optional_u64, Migration, Store},
};
use async_trait::async_trait;
use cortexkit_role_media::errors::{
    routing_refusal_class, Failure, Refusal, RefusalClass, RefusalDetail,
};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest, AccountMode, ExpectedPin},
    account_release::AccountReleaseRequest,
    engine_measurements::{EngineEvalRequest, EngineMeasurementAnswer, EngineReportRequest},
    observe::{AccountObserveRequest, ObserveKind},
};
use rusqlite::{params, OptionalExtension, ToSql, Transaction};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, RwLock};

pub(super) const MIGRATIONS: &[Migration] = &[
    Migration {
        module: "routing",
        version: 1,
        sql: include_str!("schema.sql"),
    },
    Migration {
        module: "routing",
        version: 2,
        sql: include_str!("due.sql"),
    },
    Migration {
        module: "routing",
        version: 3,
        sql: include_str!("late_reports.sql"),
    },
];

/// How soon a report is sent again when the permission has already run out. There are
/// days left for it then.
const LATE_REPORT_RETRY_MS: u64 = 60_000;

const BY_ADMISSION: &str = "SELECT state FROM routing_admissions WHERE admission_id = ?1";
const BY_JOB: &str = "SELECT state FROM routing_admissions WHERE job_id = ?1";
const OPEN: &str = "SELECT admission_id, job_id FROM routing_admissions
    WHERE released = 0 ORDER BY admission_id";
const NEXT_DUE_MS: &str = "SELECT CAST(min(due_ms) AS INTEGER) FROM routing_admissions";
/// All admissions due at the earliest time, if that time has come.
const DUE: &str = "SELECT state FROM routing_admissions
    WHERE due_ms = (SELECT min(due_ms) FROM routing_admissions) AND due_ms <= ?1";
#[cfg(test)]
pub(super) const QUERIES: [&str; 5] = [BY_ADMISSION, BY_JOB, OPEN, NEXT_DUE_MS, DUE];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionState {
    Missing,
    Queued,
    Running,
    /// Running, and its provider has accepted it. It goes on without a permission.
    Accepted,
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
    /// The permission has run out while the provider worked on the job, so only the
    /// reports about it are left, until this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reports_until_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_search: Option<Box<other_key::JobSearch>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct WaitingReport {
    request: AccountObserveRequest,
    /// A report behind another one may not have been sent at all.
    tried: bool,
}

impl Admission {
    fn new(request: AccountForRequest, answer: AccountForAnswer, now: u64) -> Self {
        let mut row = Self {
            request,
            answer,
            answered_at_ms: now,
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
            reports_until_ms: None,
            key_search: None,
        };
        row.schedule();
        row
    }

    fn validity(&self) -> u64 {
        if let Some(until) = self.reports_until_ms {
            until
        } else if self.started {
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
    /// When something is next due, and what: 0 expiry, 1 renewal, 2 finish,
    /// 3 waiting reports. Several due at the same time go in that order. The
    /// `due_ms` column holds the same time.
    fn due(&self) -> Option<(u64, u8)> {
        if self.released() {
            return self.finish_due_ms.map(|due| (due, 2));
        }
        [
            Some((self.validity(), 0)),
            self.renew_at_ms.map(|due| (due, 1)),
            self.waiting_due_ms.map(|due| (due, 3)),
        ]
        .into_iter()
        .flatten()
        .min()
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

/// A durable admission coordinator. Shutdown joins operations on stored rows,
/// but not first admissions that are still waiting for the peer to answer.
/// Bind the job owner weakly after constructing Jobs, which itself holds routing.
pub struct Routing {
    store: Arc<Mutex<Store>>,
    clock: Arc<dyn Clock>,
    peer: Arc<dyn RoutingService>,
    work: OnceLock<Weak<dyn AdmissionWork>>,
    renewal_retry_ms: u64,
    gate: AsyncMutex<()>,
    reports: Mutex<HashMap<String, Weak<AsyncMutex<()>>>>,
    timer: AsyncMutex<()>,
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
            reports: Mutex::default(),
            timer: AsyncMutex::new(()),
            lifecycle: RwLock::new(false),
        }
    }

    pub fn bind_work(&self, work: Weak<dyn AdmissionWork>) -> Result<(), Refusal> {
        self.work.set(work).map_err(|_| storage())
    }

    fn lease(&self) -> Result<tokio::sync::RwLockReadGuard<'_, bool>, Refusal> {
        // A queued shutdown writer must not block a request made by a lapse
        // callback that already holds a read lease.
        self.lifecycle.try_read().map_err(|_| unavailable())
    }

    /// Keep a single admission's reports, renewal, and finish ordered without
    /// making a different admission wait for the peer.
    fn turn(&self, id: &str) -> Arc<AsyncMutex<()>> {
        let mut active = self.reports.lock().unwrap();
        active.retain(|_, entry| entry.strong_count() > 0);
        let entry = active.entry(id.into()).or_default();
        entry.upgrade().unwrap_or_else(|| {
            let turn = Arc::new(AsyncMutex::new(()));
            *entry = Arc::downgrade(&turn);
            turn
        })
    }

    fn checked_answer(
        &self,
        request: &AccountForRequest,
        row: Admission,
    ) -> Result<AccountForAnswer, Refusal> {
        if !row.request.same_body(request)
            || row.released()
            || row.lapsed
            || self.clock.now_ms() >= row.validity()
        {
            return Err(refusal("admission_lapsed", RefusalClass::Permanent));
        }
        Ok(row.answer)
    }

    fn work(&self) -> Result<Arc<dyn AdmissionWork>, Refusal> {
        self.work.get().and_then(Weak::upgrade).ok_or_else(storage)
    }

    fn read(&self, query: &str, key: impl ToSql) -> Result<Vec<Admission>, Refusal> {
        let store = self.store.lock().map_err(|_| storage())?;
        let mut statement = store.connection().prepare_cached(query).map_err(db)?;
        let states = statement
            .query_map([key], |row| row.get::<_, String>(0))
            .map_err(db)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db)?;
        drop(statement);
        drop(store);
        states
            .iter()
            .map(|state| serde_json::from_str(state).map_err(|_| storage()))
            .collect()
    }

    fn admission(&self, admission_id: &str) -> Result<Option<Admission>, Refusal> {
        Ok(self.read(BY_ADMISSION, admission_id)?.pop())
    }

    /// The admission and job ids of every admission that isn't released.
    fn open(&self) -> Result<Vec<(String, String)>, Refusal> {
        let store = self.store.lock().map_err(|_| storage())?;
        let mut statement = store.connection().prepare_cached(OPEN).map_err(db)?;
        let open = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(db)?
            .collect::<Result<_, _>>()
            .map_err(db)?;
        Ok(open)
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
            .map_err(db)?;
        Ok(())
    }

    fn keep_replacement(&self, original: &str, row: &Admission) -> Result<bool, Refusal> {
        let mut store = self.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(db)?;
        // Usage and recovery read the job's copy, while the live lane reads the
        // routing row. Neither may see the new admission without the other.
        let changed = tx
            .execute(
                "UPDATE jobs SET admission=?2 WHERE id=?1 AND status='queued'",
                params![
                    row.request.conversation_key,
                    serde_json::to_string(&row.answer).map_err(|_| storage())?
                ],
            )
            .map_err(db)?;
        if changed != 1 {
            return Ok(false);
        }
        let changed = tx.execute(
            "UPDATE routing_admissions SET admission_id=?2,state=?3 WHERE admission_id=?1 AND job_id=?4",
            params![original, row.request.admission_id, serde_json::to_string(row).map_err(|_| storage())?, row.request.conversation_key],
        ).map_err(db)?;
        if changed != 1 {
            return Ok(false);
        }
        tx.commit().map_err(db)?;
        Ok(true)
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
            .map_err(db)?;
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
            .read(BY_JOB, job_id)?
            .pop()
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
        tokio::time::timeout(ADMISSION_ANSWER, self.peer.account_for(request))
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
                        error.detail.retry_after_ms =
                            Some(until.saturating_sub(self.clock.now_ms()));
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
            Duration::from_millis(REPORT_WAIT_MS),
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
            Err(error) => match report_refusal(error) {
                ReportRefusal::Later(Some(wait)) => {
                    row.finish_due_ms = self.retry_due(row, Some(wait));
                    self.save(row)?;
                }
                // Asking on for days would change nothing.
                ReportRefusal::Final if row.reports_until_ms.is_some() => {
                    row.finish_due_ms = None;
                    row.reports_until_ms = Some(self.clock.now_ms());
                    self.save(row)?;
                }
                _ => {}
            },
        }
        Ok(answer)
    }

    fn retry_due(&self, row: &Admission, wait: Option<u64>) -> Option<u64> {
        let unnamed = match row.reports_until_ms {
            Some(_) => LATE_REPORT_RETRY_MS,
            None => REPORT_WAIT_MS,
        };
        self.clock
            .now_ms()
            .checked_add(wait.unwrap_or(unnamed))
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
            .saturating_add(wait.unwrap_or(REPORT_WAIT_MS))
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
        let refused = tokio::time::timeout(Duration::from_millis(REPORT_WAIT_MS), async {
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
        request.other_key = None;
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
        let renewed = self
            .call_for(request)
            .await
            .and_then(|answer| check_renewal(&row.answer, answer));
        match renewed {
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
        for (admission_id, job_id) in self.open()? {
            let state = work.admission_state(&job_id).await?;
            if state != AdmissionState::Terminal && !(startup && state == AdmissionState::Missing) {
                continue;
            }
            let Ok(_turn) = self.turn(&admission_id).try_lock_owned() else {
                continue;
            };
            // Another caller may have released it meanwhile, or deleted it with
            // its job.
            if let Some(mut row) = self.admission(&admission_id)?.filter(|row| !row.released()) {
                self.release(&mut row, self.clock.now_ms())?;
            }
        }
        Ok(())
    }

    fn next_due_ms(&self) -> Result<Option<u64>, Refusal> {
        self.store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .prepare_cached(NEXT_DUE_MS)
            .and_then(|mut statement| statement.query_row([], |row| read_optional_u64(row, 0)))
            .map_err(db)
    }

    /// The admissions with something due at `now`, in the order to act on them.
    fn due(&self, now: u64) -> Result<Vec<String>, Refusal> {
        let now = i64::try_from(now).unwrap_or(i64::MAX);
        let mut due: Vec<_> = self
            .read(DUE, now)?
            .into_iter()
            .filter_map(|row| {
                let (due, kind) = row.due()?;
                Some((due, kind, row.request.admission_id))
            })
            .collect();
        due.sort();
        Ok(due.into_iter().map(|(_, _, id)| id).collect())
    }

    /// Whether the job goes on although its permission has run out, because its provider
    /// has accepted it. The admission is then kept for the reports about the job, but
    /// it is never renewed again.
    async fn outlives(
        &self,
        work: &dyn AdmissionWork,
        row: &mut Admission,
        now: u64,
    ) -> Result<bool, Refusal> {
        if row.reports_until_ms.is_some()
            || work.admission_state(&row.request.conversation_key).await?
                != AdmissionState::Accepted
        {
            return Ok(false);
        }
        row.lapsed = true;
        row.renew_at_ms = None;
        row.reports_until_ms = Some(now.saturating_add(LATE_REPORTS_MS));
        self.save(row)?;
        Ok(true)
    }

    /// Act on the first due admission that isn't waiting for an answer. If all of
    /// them are, `wait` says whether to wait for the first one.
    async fn fire(&self, now: u64, wait: bool) -> Result<bool, Refusal> {
        // A lapse calls into Jobs without holding its admission turn. Prevent
        // another timer pass from claiming that lapse while the callback runs.
        let _timer = if wait {
            self.timer.lock().await
        } else if let Ok(timer) = self.timer.try_lock() {
            timer
        } else {
            return Ok(false);
        };
        let due = self.due(now)?;
        let free = due.iter().find_map(|id| {
            let turn = self.turn(id).try_lock_owned().ok()?;
            Some((id, turn))
        });
        let (id, turn) = match (free, due.first()) {
            (Some(free), _) => free,
            (None, Some(first)) if wait => (first, self.turn(first).lock_owned().await),
            _ => return Ok(false),
        };
        let Some(mut row) = self.admission(id)? else {
            return Ok(true);
        };
        let Some((_, kind)) = row.due().filter(|(due, _)| *due <= now) else {
            return Ok(true);
        };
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
                let work = self.work()?;
                if self.outlives(&*work, &mut row, now).await? {
                    return Ok(true);
                }
                self.save(&row)?;
                // Jobs drains the attempt's reports as part of stopping it.
                drop(turn);
                if matches!(
                    work.admission_state(&row.request.conversation_key).await?,
                    AdmissionState::Queued | AdmissionState::Running
                ) {
                    work.fail_admission(&row.request.conversation_key, row.lapse_failure())
                        .await?;
                }
                let _turn = self.turn(&row.request.admission_id).lock_owned().await;
                // Another lapse callback or the completing attempt may already
                // have released the admission while the job transition ran, or
                // it was deleted with its job.
                let Some(current) = self
                    .admission(&row.request.admission_id)?
                    .filter(|row| !row.released())
                else {
                    return Ok(true);
                };
                row = current;
                // The provider can have accepted the job in the meantime.
                if self.outlives(&*work, &mut row, now).await? {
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
        let _turn = self.turn(admission_id).lock_owned().await;
        let mut row = self.admission(admission_id)?.ok_or_else(storage)?;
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
        if request.mode() != AccountMode::Admit {
            return Err(refusal("invalid_params", RefusalClass::Permanent));
        }
        request.hold_wait_max_s = Some(0);
        let _turn = self.turn(&request.admission_id).lock_owned().await;
        {
            let stopped = self.lease()?;
            if *stopped {
                return Err(unavailable());
            }
            let _gate = self.gate.lock().await;
            if let Some(row) = self.admission(&request.admission_id)? {
                return self.checked_answer(&request, row);
            }
        }
        let answer = self.call_for(request.clone()).await?;
        if let Ok(stopped) = self.lease() {
            if !*stopped {
                let _gate = self.gate.lock().await;
                if let Some(row) = self.admission(&request.admission_id)? {
                    return self.checked_answer(&request, row);
                }
                let row = Admission::new(request, answer.clone(), self.clock.now_ms());
                self.insert(&row)?;
                return Ok(answer);
            }
        }
        // A replacement process cannot recover an admission that never had a
        // row. Try returning the late grant directly, even though routing stopped.
        let id = answer.admission.id;
        let _ = self
            .call_observe(
                AccountObserveRequest::new(format!("{id}/finished"), ObserveKind::RunFinished)
                    .with_admission_id(id)
                    .with_observed_at_ms(self.clock.now_ms()),
            )
            .await;
        Err(unavailable())
    }

    async fn account_release(&self, request: AccountReleaseRequest) -> Result<(), Refusal> {
        self.peer.account_release(request).await
    }

    async fn job_key_search(&self, admission_id: &str) -> Option<other_key::JobSearch> {
        self.admission(admission_id)
            .ok()??
            .key_search
            .map(|progress| *progress)
    }

    async fn replace_job_key(&self, replacement: Replacement) -> Option<AccountForAnswer> {
        let stopped = self.lease().ok()?;
        if *stopped {
            return None;
        }
        let can_replace = |row: &Admission| {
            !row.started && !row.released() && !row.lapsed && self.clock.now_ms() < row.validity()
        };
        let question = {
            let _turn = tokio::time::timeout_at(
                replacement.until,
                self.turn(&replacement.current_id).lock_owned(),
            )
            .await
            .ok()?;
            let row = self.admission(&replacement.current_id).ok()??;
            if !can_replace(&row) {
                return None;
            }
            replacement.question(&row.request)
        };
        let grant = tokio::time::timeout_at(
            replacement.until,
            other_key::ask(self.peer.as_ref(), question.clone()),
        )
        .await
        .ok()??;
        let kept = async {
            let _turn = tokio::time::timeout_at(
                replacement.until,
                self.turn(&replacement.current_id).lock_owned(),
            )
            .await
            .ok()?;
            let old = self.admission(&replacement.current_id).ok()??;
            if !can_replace(&old) || !replacement.accepts(&question, &grant, self.clock.now_ms()) {
                return None;
            }
            let mut row = Admission::new(question.clone(), grant.clone(), self.clock.now_ms());
            row.key_search.clone_from(&replacement.progress);
            self.keep_replacement(&replacement.current_id, &row)
                .ok()?
                .then_some(())
        }
        .await
        .is_some();
        let unused = if kept {
            &replacement.current_id
        } else {
            &question.admission_id
        };
        let _ = tokio::time::timeout_at(
            replacement.until,
            other_key::release(self.peer.as_ref(), replacement.can_release, unused),
        )
        .await;
        kept.then_some(grant)
    }

    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Err(unavailable());
        }
        let admission_id = request.admission_id.as_deref().ok_or_else(storage)?;
        let _turn = self.turn(admission_id).lock_owned().await;
        let mut row = self.admission(admission_id)?.ok_or_else(storage)?;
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
        // Only saves what is owed. Settling sends it, which can take a while when
        // routing is slow.
        self.reconcile(true).await
    }
    async fn settle(&self) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Ok(());
        }
        self.reconcile(false).await?;
        while self.fire(self.clock.now_ms(), false).await? {}
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        let stopped = self.lease()?;
        if *stopped {
            return Ok(None);
        }
        let _gate = self.gate.lock().await;
        self.next_due_ms()
    }
    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        let stopped = self.lease()?;
        if !*stopped && now_ms <= self.clock.now_ms() {
            self.reconcile(false).await?;
            // The caller comes back at once while something is due. Returning
            // without having waited for it would keep a processor busy.
            self.fire(now_ms, true).await?;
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
        .map_err(db)?;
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
        .map_err(db)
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
        .map_err(db)?;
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
fn db(error: rusqlite::Error) -> Refusal {
    crate::store::sqlite_refusal(storage(), &error)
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
