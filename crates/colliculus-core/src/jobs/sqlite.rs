use super::{
    accounting, audio,
    key_check::JobKeyCheck,
    pending_budget::{self, PendingKey},
    tool::{mark_not_started, mark_unsent, release_request, ToolJobs},
    validate, vendor, Attempt, EngineBinding, EvaluationSubmission, JobOrigin, JobService,
    KeyCheck, StatusWithContext, ToolCall, ToolJobSnapshot, ToolJobTask, ToolSubmission,
    VendorWork, TOOL_PRINCIPAL,
};
use crate::{
    budget::{
        self, Approval, Attribution, BatchEstimator, Budget, Hold, ReleaseUse, SpendCheck,
        Unanswered,
    },
    clock::Clock,
    objects::ObjectService,
    privacy::MediaRules,
    retention::SweepTimer,
    routing::{AdmissionState, AdmissionWork, RoutingService},
    store::{read_optional_u64, read_u64, Migration, Store, Void},
    usage::{self, trials},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::{truncate_failure_message, Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::*,
    usage::{UsageCaller, UsageDevice},
};
use cortexkit_role_routing::account::{AccountForAnswer, AccountForRequest};
use rusqlite::{params, OptionalExtension, Params};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, OnceLock, RwLock,
    },
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, Semaphore},
    task::{JoinError, JoinHandle, JoinSet},
    time::Instant,
};

pub(super) const MIGRATIONS: &[Migration] = &[Migration {
    module: "jobs",
    version: 1,
    sql: include_str!("schema.sql"),
}, Migration {
    module: "jobs",
    version: 2,
    sql: "ALTER TABLE jobs ADD COLUMN origin TEXT CHECK(origin IS NULL OR origin='operator_eval');",
}, Migration {
    module: "jobs",
    version: 3,
    sql: "CREATE INDEX jobs_live ON jobs(status) WHERE status IN ('queued','running');
          CREATE INDEX jobs_pending_objects ON jobs(objects_linked)
              WHERE objects_linked=0 OR (ended_at_ms IS NOT NULL AND objects_ended=0);",
}, Migration {
    module: "jobs",
    version: 4,
    sql: "ALTER TABLE jobs ADD COLUMN caller_device TEXT;",
}, Migration {
    module: "jobs",
    version: 5,
    sql: "CREATE TABLE tool_jobs (
              job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
              call_id TEXT NOT NULL
          );
          CREATE INDEX tool_jobs_by_call ON tool_jobs(call_id);",
}, Migration {
    module: "jobs",
    version: 6,
    sql: "ALTER TABLE jobs ADD COLUMN budget_request_id TEXT;
          ALTER TABLE jobs ADD COLUMN budget_hold_id TEXT;
          CREATE TABLE jobs_pending_budget (
              operation TEXT NOT NULL, principal TEXT NOT NULL, client_job_id TEXT NOT NULL,
              digest BLOB NOT NULL, job_id TEXT, budget_request_id TEXT NOT NULL,
              expires_at_ms INTEGER NOT NULL,
              PRIMARY KEY (operation, principal, client_job_id, digest)
          );
          CREATE INDEX jobs_pending_budget_expiry ON jobs_pending_budget(expires_at_ms);",
}, Migration {
    module: "jobs",
    version: 7,
    // NULL means the question was asked without an estimate. The default marks
    // rows whose estimate wasn't recorded: those already here, and those the
    // previous build adds if it opens this store again.
    sql: "ALTER TABLE jobs_pending_budget ADD COLUMN est_cost_nanos INTEGER DEFAULT -1;",
}, Migration {
    module: "jobs",
    version: 8,
    sql: "CREATE INDEX jobs_finished ON jobs(ended_at_ms) WHERE ended_at_ms IS NOT NULL;",
}, Migration {
    module: "jobs",
    version: 9,
    sql: include_str!("lane.sql"),
}, Migration {
    module: "jobs",
    version: 10,
    sql: include_str!("vendor_jobs.sql"),
}, Migration {
    module: "jobs",
    version: 11,
    // The money question as it was asked at the submit. It is repeated word for word
    // when routing has chosen the key that pays, also after a restart. NULL for a job
    // that has no question of its own, or was accepted by a version without this.
    sql: "ALTER TABLE jobs ADD COLUMN budget_question TEXT;",
}, Migration {
    module: "jobs",
    version: 12,
    sql: "ALTER TABLE jobs ADD COLUMN caller_purpose TEXT;",
}];
/// A recording is in memory while it is measured, and some take two gigabytes.
const MEASURED_AT_ONCE: usize = 2;
const BUDGET_RELEASE_RETRY_MS: u64 = 30_000;
/// A provider's requests per minute are counted over this long.
const SEND_WINDOW_MS: u64 = 60_000;

mod sweep;
pub use sweep::JobReaders;

#[derive(Clone, Debug)]
pub struct LaneOptions {
    pub transcribe_concurrency: usize,
    pub queue_depth: usize,
    pub queue_full_retry_ms: u64,
    pub interactive_max_s: u64,
    pub provider_rate_per_min: BTreeMap<String, u64>,
    /// What the person lets leave their devices, by kind of media.
    pub privacy: MediaRules,
}

impl Default for LaneOptions {
    fn default() -> Self {
        Self {
            transcribe_concurrency: 2,
            queue_depth: 32,
            queue_full_retry_ms: 5_000,
            interactive_max_s: 120,
            provider_rate_per_min: BTreeMap::new(),
            privacy: MediaRules::default(),
        }
    }
}

#[derive(Clone)]
pub struct RunJob {
    pub job_id: String,
    pub principal: String,
    pub request: SubmitRequest,
    pub engine: Engine,
    pub account_provider: String,
    pub decoded_duration_ms: Option<u64>,
    pub origin: Option<JobOrigin>,
    pub budget_request_id: Option<String>,
    /// Has to be asked about the key that pays before the job is sent.
    pub key_check: Option<Arc<dyn KeyCheck>>,
    pub deadline_at_ms: Option<u64>,
    /// The provider already has this job, because the last process sent it. The
    /// attempt goes on with it and must send no new work.
    pub vendor_work: Option<VendorWork>,
    /// The lane tracks the progress of the run in here.
    pub attempt: Arc<Attempt>,
}

/// The lane owns scheduling, not engine execution. A runner's barrier observes
/// all calls to `run` already dispatched, returning the ids still paused once
/// every other dispatched call has ended. The lane then joins the ended tasks
/// so their final writes are complete before the barrier returns to its caller.
/// Dispatch reserves capacity but keeps the job queued. Before sending, the
/// runner persists its attempt start, which marks the job running in that same
/// transaction, so running always implies a recoverable attempt.
#[async_trait]
pub trait JobRunner: Send + Sync {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure>;
    /// Tool jobs cannot use the ordinary runner path, which uses module routing.
    async fn run_tool(&self, _job: RunJob, _task: &ToolJobTask) -> Result<JobOutput, Failure> {
        Err(failure("call_closed"))
    }
    async fn settle(&self, dispatched: &[Arc<Attempt>]) -> Vec<String>;
}

/// The jobs that a stop now would hit. A job of a Fonso's order isn't among them, because
/// the order is counted itself.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LaneHealth {
    pub queued: usize,
    pub running: usize,
}

#[derive(Default)]
struct Health {
    queued: AtomicUsize,
    running: AtomicUsize,
}

/// How far a job may have got for a failure to end it.
#[derive(Clone, Copy)]
enum Reach {
    Queued = 0,
    /// Queued, or running without word that its provider has accepted it.
    Unaccepted = 1,
    Any = 2,
}

struct Task {
    handle: JoinHandle<Result<(), Refusal>>,
    attempt: Arc<Attempt>,
}

impl Task {
    async fn join(self) -> Result<Result<(), Refusal>, JoinError> {
        let joined = self.handle.await;
        self.attempt.mark_joined();
        joined
    }
}

struct Inner {
    store: Arc<Mutex<Store>>,
    clock: Arc<dyn Clock>,
    engines: Arc<RwLock<Vec<EngineBinding>>>,
    options: LaneOptions,
    objects: Arc<dyn ObjectService>,
    routing: Arc<dyn RoutingService>,
    runner: Option<Arc<dyn JobRunner>>,
    budget: Budget,
    next_budget_release_ms: Mutex<Option<u64>>,
    releasing_budget: Mutex<BTreeSet<String>>,
    budget_releases: Mutex<JoinSet<()>>,
    estimator: Option<Arc<dyn BatchEstimator>>,
    restored_old_copy: AtomicBool,
    gate: AsyncMutex<()>,
    submitting: [AtomicUsize; 4],
    /// A place for each recording that is measured. Closed when the lane stops.
    measuring: Arc<Semaphore>,
    lanes: [AsyncMutex<()>; 4],
    health: Health,
    tasks: Mutex<HashMap<String, Task>>,
    /// The jobs that providers accepted from the last process, until they end.
    taken_up: Mutex<BTreeSet<String>>,
    tool_jobs: Arc<ToolJobs>,
    tool_job_ended: Notify,
    unavailable: Mutex<BTreeSet<String>>,
    sweep: SweepTimer,
    readers: OnceLock<Arc<dyn JobReaders>>,
    stopping: AtomicBool,
}

impl Inner {
    fn schedule_budget_release(&self, when: u64) {
        let mut due = self.next_budget_release_ms.lock().unwrap();
        *due = Some(due.map_or(when, |earlier| earlier.min(when)));
    }
}

/// Each instance owns its task handles; the store and clock survive replacement.
#[derive(Clone)]
pub struct Jobs(Arc<Inner>);

/// A submit waiting on a peer counts like a queued job, even if its caller leaves.
struct Place<'a>(&'a AtomicUsize);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct BudgetRelease<'a> {
    inner: &'a Inner,
    hold: String,
    answered: bool,
}

impl Drop for BudgetRelease<'_> {
    fn drop(&mut self) {
        // A task can be aborted while it waits on Spending Tracker. The row
        // still owns the hold, so the timer can try again.
        if !self.answered {
            let retry = self
                .inner
                .clock
                .now_ms()
                .saturating_add(BUDGET_RELEASE_RETRY_MS);
            self.inner.schedule_budget_release(retry);
        }
        self.inner
            .releasing_budget
            .lock()
            .unwrap()
            .remove(&self.hold);
    }
}

struct UncommittedAdmission<'a> {
    jobs: &'a Jobs,
    tool: Option<&'a Arc<ToolCall>>,
    id: Option<String>,
}

impl UncommittedAdmission<'_> {
    fn release(&mut self) -> Option<JoinHandle<()>> {
        let id = self.id.take()?;
        let request = release_request(&id, self.jobs.0.clock.now_ms());
        if let Some(call) = self.tool {
            let _ = call.routing().enqueue_release(request);
            return None;
        }
        let routing = self.jobs.0.routing.clone();
        Some(
            tokio::runtime::Handle::try_current()
                .ok()?
                .spawn(async move {
                    let _ = routing.account_observe(request).await;
                }),
        )
    }
}

impl Drop for UncommittedAdmission<'_> {
    fn drop(&mut self) {
        // A dropped request may already own a grant. Routing also expires the
        // grant if the process is gone and cannot send the finish.
        drop(self.release());
    }
}

/// What the scheduler needs of a queued or running job. Nothing here may come
/// from the table itself: see `lane.sql`.
struct LaneRow {
    seq: i64,
    job_id: String,
    kind: Kind,
    model: String,
    account_provider: String,
    local: bool,
    status: String,
    slot: Option<String>,
    evaluation: bool,
    decoded_duration_ms: Option<u64>,
    deadline: Option<u64>,
    tool_job: bool,
}

const LIVE: &str = "SELECT rowid,id,kind,model,account_provider,local,status,lane_slot,
        origin IS NOT NULL,decoded_duration_ms,deadline_at_ms,
        EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)
    FROM jobs INDEXED BY jobs_lane WHERE status IN ('queued','running') ORDER BY rowid";
const STATUS_BY_JOB: &str = "SELECT id,status,failure FROM jobs INDEXED BY jobs_status
    WHERE id=?1 AND principal=?2";
// Apps poll this while a job runs. The engine stands behind the request in a row,
// which can be long, so it is read only once there is a failure to explain.
const STATUS_WITH_CONTEXT: &str = "SELECT id,status,failure,
        CASE WHEN failure IS NOT NULL THEN kind END,
        CASE WHEN failure IS NOT NULL THEN engine END,
        CASE WHEN failure IS NOT NULL
            THEN EXISTS(SELECT 1 FROM usage_attempts WHERE job_id=jobs.id) ELSE 0 END
    FROM jobs INDEXED BY jobs_status WHERE id=?1 AND principal=?2";
const STATUS_BY_CALL: &str = "SELECT id,status,failure FROM jobs INDEXED BY jobs_status
    WHERE id IN (SELECT job_id FROM tool_jobs WHERE call_id=?1) ORDER BY rowid";
const STATUS_BY_CLIENT_ID: &str = "SELECT id,status,failure FROM jobs INDEXED BY jobs_status
    WHERE id=(SELECT id FROM jobs WHERE principal=?1 AND client_job_id=?2)
      AND EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)";

// Dispatch reserves a slot before starting a runner. An attempt that could
// send has also committed a usage row before opening the provider request.
const NEVER_DISPATCHED: &str = "status IN ('failed','cancelled') AND lane_slot IS NULL
    AND NOT EXISTS(SELECT 1 FROM usage_attempts WHERE job_id=jobs.id)";

impl LaneRow {
    fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: row.get(0)?,
            job_id: row.get(1)?,
            kind: Kind::new(row.get::<_, String>(2)?),
            model: row.get(3)?,
            account_provider: row.get(4)?,
            local: row.get(5)?,
            status: row.get(6)?,
            slot: row.get(7)?,
            evaluation: row.get(8)?,
            decoded_duration_ms: read_optional_u64(row, 9)?,
            deadline: read_optional_u64(row, 10)?,
            tool_job: row.get(11)?,
        })
    }
}

/// The lane slots in use. A dispatch pass reads them once and counts along.
#[derive(Default)]
struct Slots {
    interactive: usize,
    long: usize,
    /// For each kind that runs one job at a time.
    single: [usize; 4],
}

impl Slots {
    fn take(&mut self, kind: &Kind, slot: &str) {
        match (slot, index(kind)) {
            ("interactive", _) => self.interactive += 1,
            ("long", _) => self.long += 1,
            (_, Some(index)) => self.single[index] += 1,
            (_, None) => {}
        }
    }
}

/// A job whose stored files may still have to be tied to it, or let go.
struct ObjectWork {
    job_id: String,
    principal: String,
    client_job_id: String,
    linked: bool,
    ended: bool,
    ended_at: Option<u64>,
    tool_job: bool,
}

macro_rules! object_work {
    ($scope:literal) => {
        concat!(
            "SELECT id,principal,client_job_id,objects_linked,objects_ended,ended_at_ms,
                    EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)
             FROM jobs ",
            $scope
        )
    };
}

const OBJECT_WORK_BY_JOB: &str = object_work!("WHERE id=?1");
// Scan the pending-only index: SQLite can otherwise scan all jobs to avoid sorting by rowid.
const PENDING_OBJECT_WORK: &str = object_work!(
    "INDEXED BY jobs_pending_objects
     WHERE objects_linked=0 OR (ended_at_ms IS NOT NULL AND objects_ended=0) ORDER BY rowid"
);

impl ObjectWork {
    fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            job_id: row.get(0)?,
            principal: row.get(1)?,
            client_job_id: row.get(2)?,
            linked: row.get(3)?,
            ended: row.get(4)?,
            ended_at: read_optional_u64(row, 5)?,
            tool_job: row.get(6)?,
        })
    }
}

impl Jobs {
    pub fn new(
        store: Arc<Mutex<Store>>,
        clock: Arc<dyn Clock>,
        engines: Vec<Engine>,
        options: LaneOptions,
        objects: Arc<dyn ObjectService>,
        routing: Arc<dyn RoutingService>,
        runner: Option<Arc<dyn JobRunner>>,
    ) -> Self {
        Self::with_shared_engines(
            store,
            clock,
            Arc::new(RwLock::new(
                engines.into_iter().map(EngineBinding::from).collect(),
            )),
            options,
            objects,
            routing,
            runner,
        )
    }

    /// New submissions use the current declared facts; accepted jobs retain
    /// their persisted engine even when a later declaration removes it.
    pub fn with_shared_engines(
        store: Arc<Mutex<Store>>,
        clock: Arc<dyn Clock>,
        engines: Arc<RwLock<Vec<EngineBinding>>>,
        options: LaneOptions,
        objects: Arc<dyn ObjectService>,
        routing: Arc<dyn RoutingService>,
        runner: Option<Arc<dyn JobRunner>>,
    ) -> Self {
        Self(Arc::new(Inner {
            store,
            clock,
            engines,
            options,
            objects,
            routing,
            runner,
            budget: Budget::default(),
            next_budget_release_ms: Mutex::default(),
            releasing_budget: Mutex::default(),
            restored_old_copy: AtomicBool::new(false),
            budget_releases: Mutex::default(),
            estimator: None,
            gate: AsyncMutex::new(()),
            submitting: std::array::from_fn(|_| AtomicUsize::new(0)),
            measuring: Arc::new(Semaphore::new(MEASURED_AT_ONCE)),
            lanes: std::array::from_fn(|_| AsyncMutex::new(())),
            health: Health::default(),
            tasks: Mutex::default(),
            taken_up: Mutex::default(),
            tool_jobs: Arc::default(),
            tool_job_ended: Notify::new(),
            unavailable: Mutex::default(),
            sweep: SweepTimer::new(sweep::KEEP_MS),
            readers: OnceLock::new(),
            stopping: AtomicBool::new(false),
        }))
    }

    pub fn with_budget(mut self, budget: Budget, estimator: Arc<dyn BatchEstimator>) -> Self {
        let inner = Arc::get_mut(&mut self.0).expect("configure the lane before sharing it");
        inner.budget = budget;
        inner.estimator = Some(estimator);
        self
    }

    /// Finished jobs that these readers still need are not deleted. The first
    /// call wins; there is one owner of media tasks.
    pub fn bind_readers(&self, readers: Arc<dyn JobReaders>) {
        let _ = self.0.readers.set(readers);
    }

    /// Completes once a tool job has ended, also if that was since the last call.
    /// There is one listener, the driver of media tasks.
    pub async fn tool_job_ended(&self) {
        self.0.tool_job_ended.notified().await;
    }

    /// The reports that routing takes over this module's own route.
    pub async fn routing_groups(&self) -> Option<Vec<String>> {
        self.0.routing.capability_groups().await
    }

    /// Whether the lane would take another job of this kind now. A caller asks
    /// before it prepares a costly input; submitting the job checks it again.
    pub fn room_for(&self, kind: &Kind) -> Result<(), Refusal> {
        if self.0.stopping.load(Ordering::Acquire) {
            return Err(refusal("lane_paused", true));
        }
        let submitting = index(kind).map_or(0, |i| self.0.submitting[i].load(Ordering::Acquire));
        let waiting = self
            .live()?
            .iter()
            .filter(|row| row.status == "queued" && row.kind == *kind)
            .count();
        if waiting.saturating_add(submitting) >= self.0.options.queue_depth {
            let mut error = refusal("queue_full", true);
            error.detail.retry_after_ms = Some(self.0.options.queue_full_retry_ms);
            return Err(error);
        }
        Ok(())
    }

    /// Called under the gate, so two submits cannot claim the last place.
    fn take_place(&self, kind: &Kind) -> Result<Place<'_>, Refusal> {
        self.room_for(kind)?;
        let count = &self.0.submitting[index(kind).ok_or_else(storage)?];
        count.fetch_add(1, Ordering::AcqRel);
        Ok(Place(count))
    }

    fn rows<T>(
        &self,
        query: &str,
        params: impl Params,
        decode: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        let mut statement = store.connection().prepare_cached(query).map_err(db)?;
        let rows = statement
            .query_map(params, decode)
            .map_err(db)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db)?;
        Ok(rows)
    }

    fn row<T>(
        &self,
        query: &str,
        params: impl Params,
        decode: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Option<T>, Refusal> {
        Ok(self.rows(query, params, decode)?.pop())
    }

    fn live(&self) -> Result<Vec<LaneRow>, Refusal> {
        self.rows(LIVE, [], LaneRow::decode)
    }

    /// Everything an attempt needs of its job, with the request.
    fn load(&self, id: &str) -> Result<Option<RunJob>, Refusal> {
        self.row(
            "SELECT principal,request,engine,account_provider,decoded_duration_ms,
                    origin IS NOT NULL,budget_request_id,deadline_at_ms,budget_question
             FROM jobs WHERE id=?1",
            [id],
            |row| {
                let question: Option<SpendCheck> = read_optional_json(row, 8)?;
                Ok(RunJob {
                    job_id: id.into(),
                    principal: row.get(0)?,
                    request: read_json(row, 1)?,
                    engine: read_json(row, 2)?,
                    account_provider: row.get(3)?,
                    decoded_duration_ms: read_optional_u64(row, 4)?,
                    origin: row.get::<_, bool>(5)?.then_some(JobOrigin::OperatorEval),
                    budget_request_id: row.get(6)?,
                    key_check: question.map(|question| self.key_check(id, question)),
                    deadline_at_ms: read_optional_u64(row, 7)?,
                    vendor_work: None,
                    attempt: Attempt::new(id.into()),
                })
            },
        )
    }

    fn key_check(&self, id: &str, question: SpendCheck) -> Arc<dyn KeyCheck> {
        Arc::new(JobKeyCheck {
            budget: self.0.budget.clone(),
            store: self.0.store.clone(),
            clock: self.0.clock.clone(),
            job_id: id.into(),
            question,
        })
    }

    fn pending_objects(&self) -> Result<Vec<ObjectWork>, Refusal> {
        // A job can reach a terminal status before object retention is synced.
        self.rows(PENDING_OBJECT_WORK, [], ObjectWork::decode)
    }

    fn statuses(
        &self,
        query: &str,
        params: impl Params,
    ) -> Result<Vec<(String, StatusAnswer)>, Refusal> {
        self.rows(query, params, |row| Ok((row.get(0)?, read_status(row)?)))
    }

    fn status_of(&self, principal: &str, id: &str) -> Result<StatusAnswer, Refusal> {
        self.statuses(STATUS_BY_JOB, [id, principal])?
            .pop()
            .map(|(_, answer)| answer)
            .ok_or_else(|| refusal("unknown_job", false))
    }

    fn refresh(&self) -> Result<(), Refusal> {
        // A job keeps the status `queued` for a moment after it got its slot, and nothing
        // counts again when that changes.
        let (queued, running): (Vec<_>, Vec<_>) = self
            .live()?
            .into_iter()
            .filter(|row| !row.tool_job)
            .partition(|row| row.status == "queued" && row.slot.is_none());
        let health = &self.0.health;
        health.queued.store(queued.len(), Ordering::Release);
        health.running.store(running.len(), Ordering::Release);
        Ok(())
    }

    fn interactive(&self, row: &LaneRow) -> bool {
        // Reference evaluation must leave the reserved interactive slot free
        // even when its clips are short enough to qualify as phone work.
        row.kind == Kind::Transcribe
            && !row.evaluation
            && row.decoded_duration_ms.is_some_and(|duration| {
                u128::from(duration) <= u128::from(self.0.options.interactive_max_s) * 1_000
            })
    }

    fn free_slot(&self, row: &LaneRow, slots: &Slots) -> Option<&'static str> {
        if row.kind != Kind::Transcribe {
            return (slots.single[index(&row.kind)?] == 0).then_some("single");
        }
        if self.interactive(row) && slots.interactive == 0 {
            return Some("interactive");
        }
        (slots.long < self.0.options.transcribe_concurrency).then_some("long")
    }

    /// The provider a remote send is counted and capped under. Caps are keyed by
    /// the provider the engine is declared and admitted under (a vault account
    /// provider such as `openai-platform`), which is what a person sees and
    /// configures, not the catalog provider stored on the engine. A tool job
    /// keeps no admission in its row, so its row falls back to the catalog
    /// provider; the in-memory registration holds the provider it was admitted
    /// under, the same one dispatch sends it under.
    fn send_provider(&self, row: &LaneRow) -> String {
        row.tool_job
            .then(|| self.0.tool_jobs.account_provider(&row.job_id))
            .flatten()
            .unwrap_or_else(|| row.account_provider.clone())
    }

    fn rate_due(&self, row: &LaneRow, now: u64) -> Result<Option<u64>, Refusal> {
        if row.local {
            return Ok(None);
        }
        let provider = self.send_provider(row);
        let Some(&limit) = self.0.options.provider_rate_per_min.get(&provider) else {
            return Ok(None);
        };
        let store = self.0.store.lock().map_err(|_| storage())?;
        let cutoff = now
            .checked_sub(SEND_WINDOW_MS)
            .map(i64::try_from)
            .transpose()
            .map_err(|_| storage())?;
        let (count, first) = store.connection().query_row("SELECT count(*), min(sent_at_ms) FROM job_provider_sends WHERE provider=?1 AND (?2 IS NULL OR sent_at_ms > ?2)", params![provider, cutoff], |row| Ok((read_u64(row, 0)?, read_optional_u64(row, 1)?))).map_err(db)?;
        Ok(if count >= limit {
            Some(first.map_or(u64::MAX, |first| first.saturating_add(SEND_WINDOW_MS)))
        } else {
            None
        })
    }

    async fn sync_objects(&self, work: &ObjectWork) -> Result<(), Refusal> {
        let id = work.job_id.as_str();
        if !work.linked {
            let request: SubmitRequest = self
                .row("SELECT request FROM jobs WHERE id=?1", [id], |row| {
                    read_json(row, 0)
                })?
                .ok_or_else(storage)?;
            for (_, value) in validate::media(&request) {
                if let Some(object) = &value.object_id {
                    self.0
                        .objects
                        .reference_for_job(&work.principal, object, id)
                        .await?;
                }
            }
            self.0
                .store
                .lock()
                .map_err(|_| storage())?
                .connection()
                .execute("UPDATE jobs SET objects_linked=1 WHERE id=?1", [id])
                .map_err(db)?;
        }
        if let Some(ended_at) = work.ended_at.filter(|_| !work.ended) {
            let output: Option<JobOutput> = self
                .row("SELECT output FROM jobs WHERE id=?1", [id], |row| {
                    read_optional_json(row, 0)
                })?
                .ok_or_else(storage)?;
            let output = output.as_ref().map(output_objects).unwrap_or_default();
            for object in &output {
                self.0
                    .objects
                    .reference_for_job(&work.principal, object, id)
                    .await?;
            }
            if !output.is_empty() && self.output_unread(work)? {
                self.0
                    .objects
                    .job_ended_except(id, ended_at, &output)
                    .await?;
            } else {
                self.0.objects.job_ended(id, ended_at).await?;
            }
            self.0
                .store
                .lock()
                .map_err(|_| storage())?
                .connection()
                .execute("UPDATE jobs SET objects_ended=1 WHERE id=?1", [id])
                .map_err(db)?;
        }
        Ok(())
    }

    /// Whether the media task behind this job still has to hand its result on.
    fn output_unread(&self, work: &ObjectWork) -> Result<bool, Refusal> {
        let Some(readers) = self.0.readers.get().filter(|_| work.tool_job) else {
            return Ok(false);
        };
        let store = self.0.store.lock().map_err(|_| storage())?;
        let unread = readers.unread(store.connection())?;
        Ok(unread.contains(&work.client_job_id))
    }

    /// Bring the files of ended tool jobs in line with what the media tasks
    /// still have to hand on. Older versions of this module closed every
    /// reference when the job ended, so a file could expire before its task had
    /// handed it on. And a stop between handing a file on and letting go of it
    /// leaves its reference open.
    async fn sync_tool_outputs(&self) -> Result<(), Refusal> {
        let Some(readers) = self.0.readers.get() else {
            return Ok(());
        };
        let unread = {
            let store = self.0.store.lock().map_err(|_| storage())?;
            readers.unread(store.connection())?
        };
        for client_job_id in &unread {
            let row: Option<(String, Option<JobOutput>)> = self.row(
                "SELECT id,output FROM jobs WHERE principal=?1 AND client_job_id=?2
                   AND EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)",
                [TOOL_PRINCIPAL, client_job_id.as_str()],
                |row| Ok((row.get(0)?, read_optional_json(row, 1)?)),
            )?;
            let Some((id, Some(output))) = row else {
                continue;
            };
            let output = output_objects(&output);
            if !output.is_empty() {
                self.0.objects.reopen_for_job(&id, &output).await?;
            }
        }
        let open: Vec<(String, String)> = self.rows(
            "SELECT DISTINCT jobs.id,jobs.client_job_id
             FROM object_job_references AS refs CROSS JOIN jobs ON jobs.id=refs.job_id
             WHERE refs.ended_at IS NULL AND jobs.ended_at_ms IS NOT NULL
               AND EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        for (id, client_job_id) in open {
            if !unread.contains(&client_job_id) {
                self.0.objects.job_ended(&id, self.0.clock.now_ms()).await?;
            }
        }
        Ok(())
    }

    async fn stop_task(&self, id: &str) -> Result<(), Refusal> {
        let task = self.0.tasks.lock().map_err(|_| storage())?.remove(id);
        let mut began = false;
        if let Some(task) = task {
            let attempt = task.attempt.clone();
            task.handle.abort();
            if task.join().await.is_err_and(|error| !error.is_cancelled()) {
                return Err(storage());
            }
            began = attempt.began();
        }
        if self.0.taken_up.lock().map_err(|_| storage())?.remove(id) && !began {
            // The last process started the attempt, and none of this one writes its
            // usage any more.
            let mut store = self.0.store.lock().map_err(|_| storage())?;
            usage::record_ended(&mut store, id, self.0.clock.now_ms())?;
        }
        Ok(())
    }

    async fn terminal(
        &self,
        id: &str,
        status: &str,
        failure: Option<Failure>,
        output: Option<JobOutput>,
    ) -> Result<bool, Refusal> {
        self.terminal_from(id, Reach::Any, status, failure, output)
            .await
    }

    /// `terminal`, but only for a job that hasn't got further than `reach`.
    async fn terminal_from(
        &self,
        id: &str,
        reach: Reach,
        status: &str,
        failure: Option<Failure>,
        output: Option<JobOutput>,
    ) -> Result<bool, Refusal> {
        let now = self.0.clock.now_ms();
        let changed = {
            let call = self.0.tool_jobs.call(id);
            let _close = call.as_deref().map(ToolCall::lock).transpose()?;
            let store = self.0.store.lock().map_err(|_| storage())?;
            store.connection().execute("UPDATE jobs SET status=?2,failure=?3,output=?4,ended_at_ms=?5 WHERE id=?1 AND (status='queued' OR (status='running' AND (?6=2 OR (?6=1 AND NOT EXISTS(SELECT 1 FROM vendor_jobs WHERE job_id=jobs.id)))))", params![id, status, failure.as_ref().map(serde_json::to_string).transpose().map_err(|_| storage())?, output.as_ref().map(serde_json::to_string).transpose().map_err(|_| storage())?, i64::try_from(now).map_err(|_| storage())?, reach as i64]).map_err(db)? != 0
        };
        if changed {
            self.0.tool_jobs.finish(id, now);
            self.refresh()?;
            if let Some(failure) = &failure {
                if let Some(job) = self.load(id)? {
                    super::log_failure(id, &job.principal, &job.request, &job.engine, failure);
                }
            }
            if let Some(work) = self.row(OBJECT_WORK_BY_JOB, [id], ObjectWork::decode)? {
                self.sync_objects(&work).await?;
                self.announce_end(&work);
            }
        }
        Ok(changed)
    }

    fn announce_end(&self, work: &ObjectWork) {
        if work.tool_job {
            self.0.tool_job_ended.notify_one();
        }
    }

    /// First terminal status wins, including a cancel that beats the runner's reply.
    pub async fn finish(
        &self,
        id: &str,
        outcome: Result<JobOutput, Failure>,
    ) -> Result<(), Refusal> {
        let _gate = self.0.gate.lock().await;
        let now = self.0.clock.now_ms();
        let live = self.live()?.into_iter().find(|row| row.job_id == id);
        let Some(row) = live else {
            // Atomic accounting may already have fixed the outcome. Complete
            // object retention and schedule the next job without repeating that write.
            let work = self
                .row(OBJECT_WORK_BY_JOB, [id], ObjectWork::decode)?
                .ok_or_else(|| refusal("unknown_job", false))?;
            self.0.tool_jobs.finish(id, now);
            self.sync_objects(&work).await?;
            self.announce_end(&work);
            self.refresh()?;
            drop(_gate);
            return self.dispatch_then_release([id]).await;
        };
        match accounting::in_time(row.deadline, now, outcome) {
            Ok(output) => {
                self.terminal(id, "done", None, Some(output)).await?;
            }
            Err(error) if row.tool_job && row.status == "queued" && error.code == "call_closed" => {
                self.terminal(id, "cancelled", None, None).await?;
            }
            Err(mut failure) => {
                failure.message = truncate_failure_message(&failure.message);
                self.terminal(id, "failed", Some(failure), None).await?;
            }
        }
        drop(_gate);
        self.dispatch_then_release([id]).await
    }

    async fn dispatch_then_release<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), Refusal> {
        let mut result = self.dispatch().await.map(drop);
        for id in ids {
            result = result.and(self.release_unused_budget(id).await);
        }
        result
    }

    async fn release_unused_budget(&self, id: &str) -> Result<(), Refusal> {
        if !self.0.budget.enabled() {
            return Ok(());
        }
        let (mut claim, usage) = {
            let mut active = self.0.releasing_budget.lock().map_err(|_| storage())?;
            let store = self.0.store.lock().map_err(|_| storage())?;
            let hold: Option<(String, bool)> = store
                .connection()
                .query_row(
                    &format!("SELECT budget_hold_id, {NEVER_DISPATCHED} FROM jobs
                        WHERE id=?1 AND budget_hold_id IS NOT NULL AND status NOT IN ('queued','running')"),
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(db)?;
            let Some((hold, never_dispatched)) =
                hold.filter(|(hold, _)| active.insert(hold.clone()))
            else {
                return Ok(());
            };
            let usage = if never_dispatched && !self.0.restored_old_copy.load(Ordering::Acquire) {
                ReleaseUse::NothingSent
            } else {
                ReleaseUse::MayHaveBeenSent
            };
            (
                BudgetRelease {
                    inner: &self.0,
                    hold,
                    answered: false,
                },
                usage,
            )
        };
        let hold = Hold::from_stored(claim.hold.clone());
        if matches!(
            self.0.budget.release(&hold, usage).await,
            Ok(_) | Err(Unanswered::OtherOwner)
        ) {
            self.0
                .store
                .lock()
                .map_err(|_| storage())?
                .connection()
                .execute(
                    "UPDATE jobs SET budget_hold_id=NULL WHERE id=?1 AND budget_hold_id=?2",
                    (id, &claim.hold),
                )
                .map_err(db)?;
            claim.answered = true;
        }
        Ok(())
    }

    fn release_in_background(&self, jobs: Vec<String>) {
        if self.0.budget.enabled() && !jobs.is_empty() {
            let mut releases = self.0.budget_releases.lock().unwrap();
            if self.0.stopping.load(Ordering::Acquire) {
                return;
            }
            while releases.try_join_next().is_some() {}
            let service = self.clone();
            for id in jobs {
                let service = service.clone();
                releases.spawn(async move {
                    let _ = service.release_unused_budget(&id).await;
                });
            }
        }
    }

    async fn release_terminal_holds(&self) -> Result<(), Refusal> {
        let unused = {
            let store = self.0.store.lock().map_err(|_| storage())?;
            let mut stmt = store.connection().prepare(
                "SELECT id FROM jobs WHERE budget_hold_id IS NOT NULL AND status NOT IN ('queued','running')",
            ).map_err(db)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(db)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(db)?
        };
        for id in unused {
            self.release_unused_budget(&id).await?;
        }
        Ok(())
    }

    // Erase the future type because completion dispatches the next queued job,
    // whose task in turn completes through the same scheduling path.
    fn dispatch(&self) -> Pin<Box<dyn Future<Output = Result<usize, Refusal>> + Send + '_>> {
        Box::pin(async move {
            let mut released = Vec::new();
            let result = self.dispatch_locked(&mut released).await;
            self.release_in_background(released);
            result
        })
    }

    async fn dispatch_locked(&self, released: &mut Vec<String>) -> Result<usize, Refusal> {
        let _gate = self.0.gate.lock().await;
        if self.0.stopping.load(Ordering::Acquire) {
            return Ok(0);
        }
        for work in self.pending_objects()? {
            self.sync_objects(&work).await?;
        }
        let now = self.0.clock.now_ms();
        let (late, live): (Vec<_>, Vec<_>) = self
            .live()?
            .into_iter()
            .partition(|row| accounting::late(row.deadline, now));
        for row in late {
            let failure = Some(accounting::deadline_exceeded());
            if self.terminal(&row.job_id, "failed", failure, None).await? {
                self.stop_task(&row.job_id).await?;
                released.push(row.job_id);
            }
        }
        let Some(runner) = &self.0.runner else {
            return Ok(0);
        };
        let mut slots = Slots::default();
        let (mut queued, mut taken_up) = (Vec::new(), Vec::new());
        for row in live {
            if let Some(slot) = &row.slot {
                slots.take(&row.kind, slot);
            }
            if row.status == "running" {
                if self.waits_to_go_on(&row.job_id)? {
                    taken_up.push(row);
                }
            } else if row.slot.is_none() {
                queued.push(row);
            }
        }
        queued.sort_by_key(|row| (!self.interactive(row), row.seq));
        let mut started = 0;
        for row in taken_up {
            let tool = if row.tool_job {
                // Recovery must reattach the media task's scoped routing handle
                // before the job can report on the provider's result.
                let Some((task, _)) = self.0.tool_jobs.attempt(&row.job_id) else {
                    continue;
                };
                Some(task)
            } else {
                None
            };
            let mut job = self.load(&row.job_id)?.ok_or_else(storage)?;
            job.vendor_work = self.vendor_work(&row.job_id)?;
            let work = job.vendor_work.as_ref().ok_or_else(storage)?;
            job.account_provider
                .clone_from(&work.admission.account.provider);
            self.start(runner, job, tool)?;
            started += 1;
        }
        for row in queued {
            if self
                .0
                .unavailable
                .lock()
                .map_err(|_| storage())?
                .contains(&row.model)
            {
                continue;
            }
            let _lane = self.0.lanes[index(&row.kind).ok_or_else(storage)?]
                .lock()
                .await;
            let Some(slot) = self.free_slot(&row, &slots) else {
                continue;
            };
            if self.rate_due(&row, now)?.is_some() {
                continue;
            }
            let tool = if row.tool_job {
                let Some(tool) = self.0.tool_jobs.attempt(&row.job_id) else {
                    if self.terminal(&row.job_id, "cancelled", None, None).await? {
                        released.push(row.job_id);
                    }
                    continue;
                };
                Some(tool)
            } else {
                None
            };
            let mut job = self.load(&row.job_id)?.ok_or_else(storage)?;
            let tool_task = tool.map(|(task, provider)| {
                // The registration that rate_due read is the one the
                // attempt sends under, so the cap and the send agree.
                job.account_provider = provider;
                job.key_check = job.key_check.take().or_else(|| task.call().key_check());
                task
            });
            let reserve = || {
                let mut store = self.0.store.lock().map_err(|_| storage())?;
                let tx = store.transaction().map_err(db)?;
                tx.execute(
                    "UPDATE jobs SET lane_slot=?2 WHERE id=?1 AND status='queued'",
                    params![row.job_id, slot],
                )
                .map_err(db)?;
                if !row.local {
                    expire_sends(&tx, now)?;
                    tx.execute(
                        "INSERT INTO job_provider_sends(provider,sent_at_ms) VALUES (?1,?2)",
                        params![
                            job.account_provider,
                            i64::try_from(now).map_err(|_| storage())?
                        ],
                    )
                    .map_err(db)?;
                }
                tx.commit().map_err(db)
            };
            if let Some(task) = &tool_task {
                match task.call().while_open(reserve) {
                    Err(error) if error.code == "call_closed" => continue,
                    result => result?,
                }
            } else {
                reserve()?;
            }
            slots.take(&row.kind, slot);
            self.start(runner, job, tool_task)?;
            started += 1;
        }
        if started > 0 {
            self.refresh()?;
        }
        Ok(started)
    }

    fn start(
        &self,
        runner: &Arc<dyn JobRunner>,
        job: RunJob,
        tool_task: Option<ToolJobTask>,
    ) -> Result<(), Refusal> {
        let service = self.clone();
        let runner = runner.clone();
        let id = job.job_id.clone();
        let attempt = job.attempt.clone();
        // The task owns this future before it is spawned, so an abort that comes
        // before its first poll is recorded too.
        let work = attempt.track(async move {
            let outcome = match &tool_task {
                Some(task) => runner.run_tool(job, task).await,
                None => runner.run(job).await,
            };
            (outcome, tool_task)
        });
        let finished_id = id.clone();
        let handle = tokio::spawn(async move {
            let (outcome, tool_task) = work.await;
            let finished = service.finish(&finished_id, outcome).await;
            drop(tool_task);
            finished
        });
        self.0
            .tasks
            .lock()
            .map_err(|_| storage())?
            .insert(id, Task { handle, attempt });
        Ok(())
    }

    fn vendor_work(&self, id: &str) -> Result<Option<VendorWork>, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        vendor::load(store.connection(), id)
    }

    /// Whether a provider accepted this job from the last process, and no attempt of
    /// this one asks about it yet.
    fn waits_to_go_on(&self, id: &str) -> Result<bool, Refusal> {
        let taken_up = self.0.taken_up.lock().map_err(|_| storage())?.contains(id);
        Ok(taken_up && !self.0.tasks.lock().map_err(|_| storage())?.contains_key(id))
    }

    /// The permission that a tool job was sent under by the last process, if its
    /// provider has accepted it and nobody goes on with it yet.
    pub fn accepted_tool_job(&self, id: &str) -> Result<Option<AccountForAnswer>, Refusal> {
        if !self.waits_to_go_on(id)? {
            return Ok(None);
        }
        Ok(self.vendor_work(id)?.map(|work| work.admission))
    }

    /// Lets such a job go on. `call` reports to routing about it from now on.
    pub fn take_up_tool_job(&self, id: &str, call: Arc<ToolCall>, admission: &AccountForAnswer) {
        self.0.tool_jobs.register(
            id.to_owned(),
            call,
            admission.account.provider.clone(),
            Some(admission.admission.id.clone()),
        );
    }

    /// Ends the accepted tool jobs that no media task has taken up. Nobody would ever
    /// collect their results.
    pub async fn end_unowned_tool_jobs(&self) -> Result<(), Refusal> {
        let gate = self.0.gate.lock().await;
        let mut ended = Vec::new();
        for row in self.live()?.into_iter().filter(|row| row.tool_job) {
            if self.waits_to_go_on(&row.job_id)? && self.0.tool_jobs.call(&row.job_id).is_none() {
                self.terminal(
                    &row.job_id,
                    "failed",
                    Some(failure("module_restarted")),
                    None,
                )
                .await?;
                self.stop_task(&row.job_id).await?;
                ended.push(row.job_id);
            }
        }
        drop(gate);
        // Recovery still has to take up ordinary jobs before dispatch resumes.
        self.release_in_background(ended);
        Ok(())
    }
}

#[async_trait]
impl AdmissionWork for Jobs {
    async fn admission_state(&self, job_id: &str) -> Result<AdmissionState, Refusal> {
        let found: Option<(String, bool)> = self.row(
            "SELECT status,EXISTS(SELECT 1 FROM vendor_jobs WHERE job_id=jobs.id)
             FROM jobs INDEXED BY jobs_status WHERE id=?1",
            [job_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(
            match found.as_ref().map(|(status, at)| (status.as_str(), *at)) {
                None => AdmissionState::Missing,
                Some(("queued", _)) => AdmissionState::Queued,
                Some(("running", true)) => AdmissionState::Accepted,
                Some(("running", false)) => AdmissionState::Running,
                Some(_) => AdmissionState::Terminal,
            },
        )
    }

    async fn fail_admission(&self, job_id: &str, failure: Failure) -> Result<(), Refusal> {
        let gate = self.0.gate.lock().await;
        // An attempt marks its job running before it sends anything, so a job that
        // ends out of the queue was never sent.
        let mut ended = false;
        if self.0.tool_jobs.call(job_id).is_some() {
            let mut unsent = failure.clone();
            mark_unsent(&mut unsent);
            ended = self
                .terminal_from(job_id, Reach::Queued, "failed", Some(unsent), None)
                .await?;
        }
        // A job that its provider has accepted goes on without the permission.
        let ended = ended
            || self
                .terminal_from(job_id, Reach::Unaccepted, "failed", Some(failure), None)
                .await?;
        if ended {
            self.stop_task(job_id).await?;
        }
        drop(gate);
        // Routing settles before the job scheduler, so do not dispatch from a
        // lapse callback while other expired admissions still need to be stopped.
        if ended && self.0.budget.enabled() {
            // The lane's timer dispatches before returning the hold, without
            // asking Spending Tracker inside the routing callback.
            self.0.schedule_budget_release(self.0.clock.now_ms());
        }
        Ok(())
    }
}

impl Jobs {
    /// Internal media submission. Attribution and the deadline are not taken
    /// from a wire media request.
    pub async fn submit_tool(
        &self,
        call: &Arc<ToolCall>,
        mut submission: ToolSubmission,
    ) -> Result<SubmitAnswer, Refusal> {
        if submission.client_job_id.get_version_num() != 4
            || submission.client_job_id.get_variant() != uuid::Variant::RFC4122
        {
            return Err(field_error("invalid_params", "client_job_id"));
        }
        if call.budget_request_id().is_some_and(str::is_empty)
            || (submission.requires_task_budget && call.budget_request_id().is_none())
        {
            return Err(field_error("invalid_params", "budget_request_id"));
        }
        let kind = match &mut submission.input {
            JobInput::Image(input) => {
                input.quality = None;
                input.references = None;
                Kind::Image
            }
            JobInput::Video(_) => Kind::Video,
            JobInput::Synthesize(_) => Kind::Synthesize,
            JobInput::Transcribe(_) => Kind::Transcribe,
            _ => return Err(field_error("invalid_params", "input")),
        };
        let mut request = SubmitRequest::new(
            submission.client_job_id.to_string(),
            kind,
            submission.input,
            submission.binding.engine.model.clone(),
        )
        .with_agent_id(submission.agent_id);
        let attribution = Attribution {
            agent_id: request.agent_id.clone(),
            project_id: call.budget_project(),
            caller: None,
        };
        request.decision_id = submission.decision_id;
        self.submit_request(
            TOOL_PRINCIPAL,
            request,
            None,
            None,
            Some((call, &submission.binding)),
            attribution,
        )
        .await
    }

    /// Recover a job's status from its persisted client id without a live call
    /// or admission. A done job's output is fetched separately.
    pub fn lookup_tool_job(
        &self,
        client_job_id: uuid::Uuid,
    ) -> Result<Option<(String, StatusAnswer)>, Refusal> {
        Ok(self
            .statuses(
                STATUS_BY_CLIENT_ID,
                params![TOOL_PRINCIPAL, client_job_id.to_string()],
            )?
            .pop())
    }

    /// The media task has recorded what became of this job, or has ended: the
    /// job's files expire like any other from now on.
    pub async fn release_tool_output(&self, client_job_id: uuid::Uuid) -> Result<(), Refusal> {
        let Some((id, answer)) = self.lookup_tool_job(client_job_id)? else {
            return Ok(());
        };
        // A job that is still live needs its inputs, and closes everything
        // itself when it ends.
        if matches!(answer.status, JobStatus::Queued | JobStatus::Running) {
            return Ok(());
        }
        self.0.objects.job_ended(&id, self.0.clock.now_ms()).await
    }

    /// Missing records cannot prove anything about a child that may have aged out.
    pub fn tool_job_never_dispatched(&self, client_job_id: uuid::Uuid) -> Result<bool, Refusal> {
        if self.0.restored_old_copy.load(Ordering::Acquire) {
            return Ok(false);
        }
        Ok(self
            .row(
                &format!(
                    "SELECT {NEVER_DISPATCHED} FROM jobs
                WHERE principal=?1 AND client_job_id=?2
                AND EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)"
                ),
                [TOOL_PRINCIPAL, &client_job_id.to_string()],
                |row| row.get(0),
            )?
            .unwrap_or(false))
    }

    /// Includes terminal jobs whose attempt or routing reports have not ended.
    pub fn tool_call(&self, job_id: &str) -> Option<Arc<ToolCall>> {
        self.0.tool_jobs.call(job_id)
    }

    /// Close the call and snapshot all accepted jobs and their replies in submit order.
    pub fn close_tool_call(
        &self,
        call: &ToolCall,
    ) -> Result<Option<Vec<ToolJobSnapshot>>, Refusal> {
        call.close_with(|| self.tool_job_statuses(call.id()))
    }

    fn tool_job_statuses(&self, call_id: &str) -> Result<Vec<(String, StatusAnswer)>, Refusal> {
        self.statuses(STATUS_BY_CALL, [call_id])
    }

    pub async fn cancel_queued_tool_jobs(&self, call: &ToolCall) -> Result<(), Refusal> {
        let gate = self.0.gate.lock().await;
        let now = self.0.clock.now_ms();
        let cancelled = {
            let state = call.lock()?;
            if !state.closed {
                return Err(refusal("internal_error", false));
            }
            let mut store = self.0.store.lock().map_err(|_| storage())?;
            let tx = store.transaction().map_err(db)?;
            let ids = tx
                .prepare(
                    "UPDATE jobs SET status='cancelled', ended_at_ms=?2, lane_slot=NULL
                          WHERE status='queued' AND id IN
                              (SELECT job_id FROM tool_jobs WHERE call_id=?1) RETURNING id",
                )
                .map_err(db)?
                .query_map(
                    params![call.id(), i64::try_from(now).map_err(|_| storage())?],
                    |row| row.get::<_, String>(0),
                )
                .map_err(db)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(db)?;
            tx.commit().map_err(db)?;
            ids
        };
        for id in &cancelled {
            self.0.tool_jobs.finish(id, now);
        }
        let mut result = Ok(());
        for id in &cancelled {
            result = self.stop_task(id).await.and(result);
        }
        result?;
        self.refresh()?;
        drop(gate);
        self.dispatch_then_release(cancelled.iter().map(String::as_str))
            .await
    }

    /// The answer to a repeated submit, if this client job id was accepted before.
    fn accepted(
        &self,
        principal: &str,
        request: &SubmitRequest,
        pinned: bool,
        tool: bool,
    ) -> Result<Option<SubmitAnswer>, Refusal> {
        let earlier: Option<(String, bool, SubmitRequest)> = self.row(
            "SELECT id,origin IS NOT NULL,request FROM jobs WHERE principal=?1 AND client_job_id=?2",
            [principal, request.client_job_id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, read_json(row, 2)?)),
        )?;
        let Some((job_id, evaluation, earlier)) = earlier else {
            return Ok(None);
        };
        if tool {
            return Err(field_error("client_job_id_reuse", "client_job_id"));
        }
        if !pinned && evaluation {
            return Err(field_error("invalid_params", "decision_id"));
        }
        let earlier = serde_json::to_value(&earlier).unwrap();
        let request = serde_json::to_value(request).unwrap();
        match [
            "kind",
            "input",
            "model",
            "decision_id",
            "deadline_ms",
            "agent_id",
        ]
        .into_iter()
        .find(|field| earlier[field] != request[field])
        {
            Some(field) => Err(field_error("client_job_id_reuse", field)),
            None => Ok(Some(SubmitAnswer::new(job_id))),
        }
    }

    /// Whether the engine is off because its replies can't be read. This is asked
    /// apart from the declaration, which changes only after the job has ended.
    fn switched_off(&self, provider: Option<&str>, model: &str) -> Result<bool, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        trials::switched_off(store.connection(), provider, model).map_err(db)
    }

    /// The declared engine that the request asks for, if it can take it.
    fn binding(
        &self,
        request: &SubmitRequest,
        pinned: Option<&EvaluationSubmission>,
        tool: Option<&EngineBinding>,
    ) -> Result<EngineBinding, Refusal> {
        let engines = self.0.engines.read().map_err(|_| storage())?;
        let declared = engines.iter().find(|binding| {
            binding.engine.kind == request.kind && binding.engine.model == request.model
        });
        if self.switched_off(
            declared.map(|binding| binding.engine.provider.as_str()),
            &request.model,
        )? {
            return Err(trials::refusal());
        }
        if let Some(chosen) = tool {
            let mut matches = engines.iter().filter(|binding| {
                binding.engine.kind == request.kind && binding.engine.model == request.model
            });
            if matches.next().is_none_or(|binding| {
                chosen.account_provider != binding.account_provider
                    || chosen.engine.local != binding.engine.local
            }) || matches.next().is_some()
            {
                return Err(refusal("internal_error", false));
            }
        }
        let binding = validate::matching(request, &engines)?;
        if pinned.is_some_and(|pin| {
            pin.provider != binding.account_provider
                || pin.model != binding.engine.model
                || binding.engine.local
        }) {
            return Err(field_error("invalid_params", "model"));
        }
        validate::limits(request, &binding.engine)?;
        Ok(binding)
    }

    /// Check the files that the request names or holds, and measure a recording.
    /// One that doesn't state its length is read through, which can take
    /// seconds, so this holds neither the gate nor an async thread for it.
    async fn measure(
        &self,
        principal: &str,
        request: &SubmitRequest,
    ) -> Result<Option<u64>, Refusal> {
        let mut decoded_duration_ms = None;
        for (field, value) in validate::media(request) {
            let place = if request.kind == Kind::Transcribe {
                let places = self.0.measuring.clone();
                Some(
                    places
                        .acquire_owned()
                        .await
                        .map_err(|_| refusal("lane_paused", true))?,
                )
            } else {
                None
            };
            let bytes = if value.object_id.is_some() {
                let (_, bytes) = self
                    .0
                    .objects
                    .resolve_input(principal, value, &field)
                    .await?;
                bytes
            } else {
                validate::inline(value)?
            };
            if let Some(place) = place {
                let mime = value.mime.clone();
                let duration = tokio::task::spawn_blocking(move || {
                    // The measurement goes on if the caller leaves, so it holds the
                    // place itself.
                    let _place = place;
                    audio::duration_ms(bytes, &mime)
                })
                .await
                .map_err(|_| storage())?;
                decoded_duration_ms =
                    Some(duration.ok_or_else(|| field_error("invalid_params", "input.audio"))?);
            }
        }
        Ok(decoded_duration_ms)
    }

    async fn submit_request(
        &self,
        principal: &str,
        request: SubmitRequest,
        pinned: Option<&EvaluationSubmission>,
        caller: Option<UsageCaller>,
        tool: Option<(&Arc<ToolCall>, &EngineBinding)>,
        attribution: Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        validate::shape(&request)?;
        let accepted = || self.accepted(principal, &request, pinned.is_some(), tool.is_some());
        let binding = || self.binding(&request, pinned, tool.map(|(_, chosen)| chosen));
        if let Some(answer) = accepted()? {
            return Ok(answer);
        }
        binding()?;
        let decoded_duration_ms = self.measure(principal, &request).await?;
        // A repeated submit takes its turn without blocking other jobs, even
        // if its first spending question has to wait for the owner.
        let _turn = self
            .0
            .budget
            .serialize(format!(
                "submit:{}:{principal}:{}",
                principal.len(),
                request.client_job_id
            ))
            .await;
        let gate = self.0.gate.lock().await;
        // Meanwhile the same job may have been accepted, or the engines changed.
        if let Some(answer) = accepted()? {
            return Ok(answer);
        }
        let declared = binding;
        let binding = declared()?;
        let engine = binding.engine;
        if request
            .decision_id
            .as_ref()
            .is_some_and(|id| id.chars().count() > 256)
            || (pinned.is_none()
                && !engine.local
                && request.decision_id.as_ref().is_none_or(|id| id.is_empty()))
        {
            return Err(field_error("invalid_params", "decision_id"));
        }
        self.check_privacy(&request.kind, engine.local)?;
        let place = self.take_place(&request.kind)?;
        drop(gate);
        let budget = &self.0.budget;
        let mut id = uuid::Uuid::new_v4().to_string();
        // A local engine costs nothing, so its job belongs to no spending decision.
        let mut budget_id = tool
            .filter(|_| !engine.local)
            .and_then(|(call, _)| call.budget_request_id())
            .map(str::to_owned);
        let mut reservation = None;
        let mut question = None;
        if budget_id.is_none() && !engine.local && budget.enabled() {
            // Remove this tool-only check when the synchronous image handler switches to task-owned spend.
            if let Some((call, _)) = tool {
                call.while_open(|| Ok(()))?;
            }
            let key = PendingKey::job(principal, &request)?;
            let mut retained = {
                let store = self.0.store.lock().map_err(|_| storage())?;
                pending_budget::expire(&store, self.0.clock.now_ms())?;
                key.load(&store)?
            };
            let current_estimate = self.0.estimator.as_ref().map_or(Ok(None), |source| {
                source.estimate(&engine, &request, decoded_duration_ms)
            })?;
            let mut caller = attribution.caller.clone();
            let until = Instant::now() + budget::SUBMIT_WAIT;
            loop {
                let (job_id, request_id, estimate, approval_owner) =
                    if let Some(pending) = &retained {
                        (
                            pending.job_id.as_deref().ok_or_else(storage)?,
                            pending.request.id.clone(),
                            pending.first_estimate(current_estimate),
                            Some(pending.request.owner.as_str()),
                        )
                    } else {
                        (
                            id.as_str(),
                            budget::mint_request_id(),
                            current_estimate,
                            None,
                        )
                    };
                let asked = attribution
                    .request(request_id.clone(), estimate, request.decision_id.clone())
                    .with_outage_allowance(tool.is_none() && request.kind == Kind::Transcribe)
                    .with_key(budget.only_key(&engine.provider, &binding.account_provider));
                let check = budget.check_until(asked.clone(), approval_owner, until);
                let verdict = if let Some(caller) = &mut caller {
                    tokio::select! {
                        biased;
                        _ = caller.changed() => {
                            let error = if retained.is_some() { budget::CheckRefusal::CardUnanswered(None) } else { budget::CheckRefusal::Unavailable(None) };
                            return Err(budget::refusal(&error, self.0.clock.now_ms()));
                        }
                        verdict = check => verdict,
                    }
                } else {
                    check.await
                };
                if let Ok(Approval::Allowed(Some(hold))) = &verdict {
                    // The guard returns the hold until the job row owns it.
                    // If the process crashes before then, Spending Tracker expires it.
                    let usage = if self.0.restored_old_copy.load(Ordering::Acquire) {
                        ReleaseUse::MayHaveBeenSent
                    } else {
                        ReleaseUse::NothingSent
                    };
                    reservation = Some(budget.reservation(Some(hold.clone()), usage));
                }
                let now = self.0.clock.now_ms();
                let store = self.0.store.lock().map_err(|_| storage())?;
                match &verdict {
                    Err(budget::CheckRefusal::OtherOwner) if retained.is_some() => {
                        key.forget(&store)?;
                        retained = None;
                        continue;
                    }
                    Err(budget::CheckRefusal::Pending { owner, .. }) => {
                        let approval = budget::OwnedId {
                            owner: owner.clone(),
                            id: request_id.clone(),
                        };
                        key.remember(&store, Some(job_id), approval, estimate, now)?;
                    }
                    Err(
                        budget::CheckRefusal::CardUnanswered(_)
                        | budget::CheckRefusal::SpendingUnsettled,
                    ) => {}
                    _ if retained.is_some() => key.forget(&store)?,
                    _ => {}
                }
                if matches!(
                    verdict.map_err(|limit| budget::refusal(&limit, now))?,
                    Approval::Allowed(_)
                ) {
                    budget_id = Some(request_id);
                }
                question = Some(serde_json::to_string(&asked).map_err(|_| storage())?);
                if let Some(pending) = retained {
                    id = pending.job_id.ok_or_else(storage)?;
                }
                break;
            }
        }
        let admit = async {
            if engine.local {
                return Ok(None);
            }
            let mut admission = AccountForRequest::new(
                &binding.account_provider,
                &engine.model,
                &id,
                format!("{id}/1"),
            );
            admission.decision_id = request.decision_id.clone();
            admission.hold_wait_max_s = Some(0);
            let answer = if let Some((call, _)) = tool {
                let reply = call.while_open(|| call.routing().enqueue_account_for(admission))?;
                reply
                    .await
                    .map_err(|_| refusal("route_unavailable", true))??
            } else {
                self.0.routing.account_for(admission).await?
            };
            Ok(Some(answer))
        };
        let mut admission = match admit.await {
            Ok(admission) => admission,
            Err(error) => {
                drop(place);
                if let Some(reservation) = reservation {
                    let _ = tokio::spawn(reservation.release()).await;
                }
                return Err(if self.0.stopping.load(Ordering::Acquire) {
                    refusal("lane_paused", true)
                } else {
                    error
                });
            }
        };
        let mut uncommitted = UncommittedAdmission {
            jobs: self,
            tool: tool.map(|(call, _)| call),
            id: admission.as_ref().map(|grant| grant.admission.id.clone()),
        };
        let mut gate = self.0.gate.lock().await;
        if admission
            .as_ref()
            .is_some_and(|grant| self.0.clock.now_ms() >= grant.pin.admission_valid_until_ms)
            && !self.0.stopping.load(Ordering::Acquire)
        {
            // Routing may have renewed the same id while the submit waited for
            // this gate. Looking up the current pin must not hold up the lane.
            drop(gate);
            let latest = if let Some((call, _)) = tool {
                call.routing().live_admission(&id).await
            } else {
                self.0.routing.live_admission(&id).await
            };
            if let Ok(latest) = latest {
                if uncommitted.id.as_ref() == Some(&latest.admission.id) {
                    admission = Some(latest);
                }
            }
            gate = self.0.gate.lock().await;
        }
        let now = self.0.clock.now_ms();
        let deadline = request
            .deadline_ms
            .map(|duration| i64::try_from(now.saturating_add(duration)).unwrap_or(i64::MAX));
        let hold_id = reservation
            .as_ref()
            .and_then(budget::Reservation::hold)
            .map(Hold::to_stored);
        let persist = || -> Result<(), Refusal> {
            let mut store = self.0.store.lock().map_err(|_| storage())?;
            let tx = store.transaction().map_err(db)?;
            // Admission can wait across a retention deadline. Re-check facts and
            // pin all inputs atomically with the job, not at the earlier resolve.
            for (field, value) in validate::media(&request) {
                if value.object_id.is_some() {
                    self.0
                        .objects
                        .reference_for_job_in_transaction(&tx, principal, value, &field, &id)?;
                }
            }
            let decoded_duration = decoded_duration_ms
                .map(i64::try_from)
                .transpose()
                .map_err(|_| storage())?;
            let accepted_at = i64::try_from(now).map_err(|_| storage())?;
            let durable_admission = if tool.is_none() {
                admission.as_ref()
            } else {
                None
            };
            let device = caller.as_ref().and_then(|caller| caller.device.as_ref());
            let purpose = caller.as_ref().and_then(|caller| caller.purpose.as_ref());
            tx.execute("INSERT INTO jobs(id,principal,client_job_id,request,engine,decoded_duration_ms,accepted_at_ms,deadline_at_ms,status,admission,objects_linked,origin,caller_device,budget_request_id,budget_hold_id,budget_question,caller_purpose) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'queued',?9,1,?10,?11,?12,?13,?14,?15)", params![id, principal, request.client_job_id, serde_json::to_string(&request).map_err(|_| storage())?, serde_json::to_string(&engine).map_err(|_| storage())?, decoded_duration, accepted_at, deadline, durable_admission.map(serde_json::to_string).transpose().map_err(|_| storage())?, pinned.map(|_| "operator_eval"), device.map(serde_json::to_string).transpose().map_err(|_| storage())?, budget_id, hold_id, question, purpose.map(|purpose| purpose.as_str())]).map_err(db)?;
            if let Some((call, _)) = tool {
                tx.execute(
                    "INSERT INTO tool_jobs(job_id,call_id) VALUES (?1,?2)",
                    params![id, call.id()],
                )
                .map_err(db)?;
            }
            tx.commit().map_err(db)?;
            if let Some((call, _)) = tool {
                // The lane gate, close lock and store lock still cover this
                // registration, so neither dispatch nor a snapshot can miss it.
                self.0.tool_jobs.register(
                    id.clone(),
                    call.clone(),
                    binding.account_provider.clone(),
                    admission.as_ref().map(|grant| grant.admission.id.clone()),
                );
            }
            Ok(())
        };
        let persisted = (|| {
            if let Some(answer) = accepted()? {
                return Ok(answer);
            }
            if self.0.stopping.load(Ordering::Acquire) {
                return Err(refusal("lane_paused", true));
            }
            let current = declared()?;
            if current.account_provider != binding.account_provider
                || current.engine.local != engine.local
            {
                return Err(field_error("unsupported", "model"));
            }
            self.check_privacy(&request.kind, current.engine.local)?;
            if admission
                .as_ref()
                .is_some_and(|grant| now >= grant.pin.admission_valid_until_ms)
            {
                return Err(refusal("admission_lapsed", true));
            }
            if let Some((call, _)) = tool {
                call.while_open(persist)?;
            } else {
                persist()?;
            }
            uncommitted.id.take();
            if let Some(reservation) = reservation.take() {
                reservation.commit();
            }
            let _ = self.refresh();
            Ok(SubmitAnswer::new(id.clone()))
        })();
        drop(place);
        drop(gate);
        let answer = match persisted {
            Ok(answer) => answer,
            Err(error) => {
                let releasing = uncommitted.release();
                if let Some(reservation) = reservation {
                    let _ = tokio::spawn(reservation.release()).await;
                }
                if let Some(releasing) = releasing {
                    let _ = releasing.await;
                }
                return Err(error);
            }
        };
        drop(_turn);
        // An execution failure after acceptance belongs to the job, never to a
        // submit refusal which would falsely promise that nothing was persisted.
        let _ = self.dispatch().await;
        Ok(answer)
    }
}

#[async_trait]
impl JobService for Jobs {
    fn check_privacy(&self, kind: &Kind, local: bool) -> Result<(), Refusal> {
        self.0.options.privacy.check(kind, local)
    }

    fn allows_names(&self, kind: &Kind) -> bool {
        self.0.options.privacy.allows_names(kind)
    }

    fn health(&self) -> LaneHealth {
        LaneHealth {
            queued: self.0.health.queued.load(Ordering::Acquire),
            running: self.0.health.running.load(Ordering::Acquire),
        }
    }

    async fn submit(
        &self,
        principal: &str,
        request: SubmitRequest,
    ) -> Result<SubmitAnswer, Refusal> {
        self.submit_request(principal, request, None, None, None, Attribution::default())
            .await
    }

    async fn submit_from_device(
        &self,
        principal: &str,
        request: SubmitRequest,
        device: UsageDevice,
    ) -> Result<SubmitAnswer, Refusal> {
        self.submit_request(
            principal,
            request,
            None,
            Some(UsageCaller::new(None, Some(device))),
            None,
            Attribution::default(),
        )
        .await
    }

    async fn submit_from_route(
        &self,
        principal: &str,
        request: SubmitRequest,
        caller: Option<UsageCaller>,
        budget: Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        self.submit_request(principal, request, None, caller, None, budget)
            .await
    }

    async fn submit_evaluation(
        &self,
        principal: &str,
        submission: EvaluationSubmission,
    ) -> Result<SubmitAnswer, Refusal> {
        if submission.input.audio.object_id.is_none() {
            return Err(field_error("invalid_params", "input.audio"));
        }
        let request = SubmitRequest::new(
            uuid::Uuid::new_v4().to_string(),
            Kind::Transcribe,
            JobInput::Transcribe(submission.input.clone()),
            submission.model.clone(),
        );
        self.submit_request(
            principal,
            request,
            Some(&submission),
            None,
            None,
            Attribution::default(),
        )
        .await
    }

    async fn status(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<StatusAnswer, Refusal> {
        self.status_of(principal, &request.job_id)
    }

    async fn status_with_context(
        &self,
        principal: &str,
        request: StatusRequest,
    ) -> Result<StatusWithContext, Refusal> {
        self.row(
            STATUS_WITH_CONTEXT,
            [request.job_id.as_str(), principal],
            |row| {
                let mut status = StatusWithContext::from(read_status(row)?);
                if status.answer.failure.is_some() {
                    // Optional evidence must not hide a failure, even in an older
                    // row whose engine was missing or could not be decoded.
                    status.kind = row
                        .get::<_, Option<String>>(3)
                        .ok()
                        .flatten()
                        .map(Kind::new);
                    let engine: Value = read_optional_json(row, 4)
                        .ok()
                        .flatten()
                        .unwrap_or_default();
                    let field = |key| engine.get(key).and_then(Value::as_str).map(str::to_owned);
                    status.provider = field("provider");
                    status.model = field("model");
                    status.attempt_started = row.get(5)?;
                }
                Ok(status)
            },
        )?
        .ok_or_else(|| refusal("unknown_job", false))
    }

    async fn result(&self, principal: &str, request: ResultRequest) -> Result<JobOutput, Refusal> {
        let (status, output): (String, Option<JobOutput>) = self
            .row(
                "SELECT status,output FROM jobs WHERE id=?1 AND principal=?2",
                [request.job_id.as_str(), principal],
                |row| Ok((row.get(0)?, read_optional_json(row, 1)?)),
            )?
            .ok_or_else(|| refusal("unknown_job", false))?;
        if status == "done" {
            let output = output.ok_or_else(storage)?;
            let objects = output_objects(&output);
            if !objects.is_empty() {
                self.0.objects.result_fetched(&objects).await?;
            }
            return Ok(output);
        }
        Err(member(
            refusal(
                "job_not_done",
                matches!(status.as_str(), "queued" | "running"),
            ),
            "status",
            json!(status),
        ))
    }

    async fn cancel(
        &self,
        principal: &str,
        request: CancelRequest,
    ) -> Result<CancelAnswer, Refusal> {
        let gate = self.0.gate.lock().await;
        // Only the job's owner may cancel it.
        self.status_of(principal, &request.job_id)?;
        let changed = self
            .terminal(&request.job_id, "cancelled", None, None)
            .await?;
        if changed {
            self.stop_task(&request.job_id).await?;
        }
        // An attempt ends its job without the gate, so it can have been first.
        let answer = self.status_of(principal, &request.job_id)?;
        drop(gate);
        let _ = self.dispatch().await;
        if changed {
            self.release_unused_budget(&request.job_id).await?;
        }
        Ok(CancelAnswer::new(answer.status))
    }

    async fn startup(&self) -> Result<(), Refusal> {
        let gate = self.0.gate.lock().await;
        let void = {
            let mut store = self.0.store.lock().map_err(|_| storage())?;
            store.unfinished_is_void().map_err(db)?
        };
        if void == Some(Void::Elsewhere) {
            // This copy can still show a queued job that another copy already sent.
            self.0.restored_old_copy.store(true, Ordering::Release);
        }
        let now = self.0.clock.now_ms();
        if self.0.budget.enabled() {
            let store = self.0.store.lock().map_err(|_| storage())?;
            pending_budget::expire(&store, now)?;
        }
        for row in self.live()? {
            if row.status == "queued" && !row.tool_job && void.is_none() {
                continue;
            }
            let mut reason = failure("module_restarted");
            if row.status == "running" && self.vendor_work(&row.job_id)?.is_some() {
                // This holds in an older copy of the store too: whoever else has the
                // job asks about the same one, and its usage has the same record id.
                if !accounting::late(row.deadline, now) {
                    self.0
                        .taken_up
                        .lock()
                        .map_err(|_| storage())?
                        .insert(row.job_id);
                    continue;
                }
                reason = accounting::deadline_exceeded();
            } else if row.status == "queued" && void != Some(Void::Elsewhere) {
                mark_not_started(&mut reason);
            }
            self.terminal(&row.job_id, "failed", Some(reason), None)
                .await?;
        }
        // A reservation is instance-local until an attempt start commits. A
        // replacement instance may dispatch that still-queued work again.
        self.0
            .store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .execute(
                "UPDATE jobs SET lane_slot=NULL WHERE status='queued' AND lane_slot IS NOT NULL",
                [],
            )
            .map_err(db)?;
        for work in self.pending_objects()? {
            self.sync_objects(&work).await?;
        }
        self.sync_tool_outputs().await?;
        self.refresh()?;
        drop(gate);
        // The module reconciles routing before dispatching recovered jobs.
        self.release_terminal_holds().await
    }

    async fn settle(&self) -> Result<(), Refusal> {
        loop {
            let started = self.dispatch().await?;
            let dispatched: Vec<_> = self
                .0
                .tasks
                .lock()
                .map_err(|_| storage())?
                .values()
                .map(|task| task.attempt.clone())
                .collect();
            let paused = if let Some(runner) = &self.0.runner {
                runner.settle(&dispatched).await
            } else {
                vec![]
            };
            let finished: Vec<_> = {
                let mut tasks = self.0.tasks.lock().map_err(|_| storage())?;
                dispatched
                    .iter()
                    .map(|attempt| attempt.job_id())
                    .filter(|id| !paused.iter().any(|paused| paused == id))
                    .filter_map(|id| tasks.remove(id))
                    .collect()
            };
            let ended = finished.len();
            for task in finished {
                task.join().await.map_err(|_| storage())??;
            }
            if started == 0 && ended == 0 {
                // Health is a best-effort snapshot. A paused attempt may have
                // lost its store and be waiting for recovery rather than a reply.
                let _ = self.refresh();
                return Ok(());
            }
        }
    }

    async fn set_model_available(&self, model: &str, available: bool) -> Result<(), Refusal> {
        {
            let mut unavailable = self.0.unavailable.lock().map_err(|_| storage())?;
            if available {
                unavailable.remove(model);
            } else {
                unavailable.insert(model.to_owned());
            }
        }
        if available {
            self.dispatch().await?;
        }
        Ok(())
    }

    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        let rows = self.live()?;
        let mut due = rows
            .iter()
            .filter_map(|row| row.deadline)
            .chain(self.next_sweep_ms()?)
            .min();
        for row in rows.iter().filter(|row| row.status == "queued") {
            if let Some(rate) = self
                .rate_due(row, self.0.clock.now_ms())?
                .filter(|rate| *rate != u64::MAX)
            {
                due = Some(due.map_or(rate, |due| due.min(rate)));
            }
        }
        if self.0.budget.enabled() {
            due = due
                .into_iter()
                .chain(
                    *self
                        .0
                        .next_budget_release_ms
                        .lock()
                        .map_err(|_| storage())?,
                )
                .min();
            let store = self.0.store.lock().map_err(|_| storage())?;
            if let Some(expiry) = pending_budget::next_expiry(&store)? {
                due = Some(due.map_or(expiry, |due| due.min(expiry)));
            }
        }
        Ok(due)
    }

    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        // At the open edge of a sliding window, recomputing the rate budget
        // already shows capacity. Still dispatch: this callback consumes the
        // wakeup that was armed before the clock advanced to that edge.
        if now_ms <= self.0.clock.now_ms() {
            let retry = if self.0.budget.enabled() {
                let _gate = self.0.gate.lock().await;
                {
                    let store = self.0.store.lock().map_err(|_| storage())?;
                    pending_budget::expire(&store, now_ms)?;
                }
                self.0
                    .next_budget_release_ms
                    .lock()
                    .map_err(|_| storage())?
                    .take_if(|due| *due <= now_ms)
                    .is_some()
            } else {
                false
            };
            self.dispatch().await?;
            self.sweep_if_due(now_ms).await?;
            if retry {
                self.release_terminal_holds().await?;
            }
        }
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), Refusal> {
        // A measurement can take long, so whoever waits for one gives up.
        self.0.measuring.close();
        let gate = self.0.gate.lock().await;
        self.0.stopping.store(true, Ordering::Release);
        let tasks = std::mem::take(&mut *self.0.tasks.lock().map_err(|_| storage())?);
        let mut releases =
            std::mem::take(&mut *self.0.budget_releases.lock().map_err(|_| storage())?);
        releases.abort_all();
        for task in tasks.values() {
            task.handle.abort();
        }
        drop(gate);
        for task in tasks.into_values() {
            if task.join().await.is_err_and(|error| !error.is_cancelled()) {
                return Err(storage());
            }
        }
        releases.shutdown().await;
        Ok(())
    }
}

/// Delete sends that no longer count towards any provider's limit.
fn expire_sends(tx: &rusqlite::Transaction<'_>, now_ms: u64) -> Result<(), Refusal> {
    let Some(cutoff) = now_ms.checked_sub(SEND_WINDOW_MS) else {
        return Ok(());
    };
    tx.execute(
        "DELETE FROM job_provider_sends WHERE sent_at_ms<=?1",
        [i64::try_from(cutoff).map_err(|_| storage())?],
    )
    .map_err(db)?;
    Ok(())
}

/// The stored files that a result names.
fn output_objects(output: &JobOutput) -> Vec<String> {
    validate::output_media(output)
        .into_iter()
        .filter_map(|value| value.object_id.clone())
        .collect()
}

fn index(kind: &Kind) -> Option<usize> {
    match kind {
        Kind::Transcribe => Some(0),
        Kind::Synthesize => Some(1),
        Kind::Image => Some(2),
        Kind::Video => Some(3),
        _ => None,
    }
}
pub(super) fn refusal(code: &str, transient: bool) -> Refusal {
    Refusal::new(
        code.into(),
        code.replace('_', " "),
        RefusalDetail::new(if transient {
            RefusalClass::Transient
        } else {
            RefusalClass::Permanent
        }),
    )
}
pub(super) fn member(mut error: Refusal, name: &str, value: Value) -> Refusal {
    error.detail.members.insert(name.into(), value);
    error
}
pub(super) fn field_error(code: &str, field: &str) -> Refusal {
    member(refusal(code, false), "field", json!(field))
}
pub(super) fn storage() -> Refusal {
    refusal("job_store_unavailable", true)
}
fn read_json<T: DeserializeOwned>(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<T> {
    read_optional_json(row, column)?.ok_or(rusqlite::Error::QueryReturnedNoRows)
}
fn read_status(row: &rusqlite::Row<'_>) -> rusqlite::Result<StatusAnswer> {
    let mut answer = StatusAnswer::new(JobStatus::new(row.get::<_, String>(1)?));
    // A job whose failure can't be read is over all the same. The caller
    // must learn that instead of asking for ever.
    answer.failure =
        read_optional_json(row, 2).unwrap_or_else(|_| Some(failure("failure_unreadable")));
    Ok(answer)
}

fn read_optional_json<T: DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(column)?
        .map(|text| serde_json::from_str(&text))
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                column,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
}
pub(super) fn db(error: rusqlite::Error) -> Refusal {
    crate::store::sqlite_refusal(storage(), &error)
}
fn failure(code: &str) -> Failure {
    Failure::new(code.into(), RefusalClass::Transient, code.replace('_', " "))
}

#[cfg(test)]
mod tests;
