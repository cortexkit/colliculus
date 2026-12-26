use super::{
    audio,
    pending_budget::{self, PendingKey},
    tool::{release_request, ToolJobs},
    validate, EngineBinding, EvaluationSubmission, JobOrigin, JobService, ToolCall,
    ToolJobSnapshot, ToolJobTask, ToolSubmission, TOOL_PRINCIPAL,
};
use crate::{
    budget::{self, Approval, Attribution, BatchEstimator, Budget},
    clock::Clock,
    objects::ObjectService,
    privacy::MediaRules,
    retention::SweepTimer,
    routing::{AdmissionState, AdmissionWork, RoutingService},
    store::{read_optional_u64, read_u64, Migration, Store},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::{truncate_failure_message, Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::*,
    usage::UsageDevice,
};
use cortexkit_role_routing::account::AccountForRequest;
use rusqlite::{params, OptionalExtension, Params};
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
use tokio::{sync::Mutex as AsyncMutex, task::JoinHandle};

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
}];

const ROW_COLUMNS: &str = "rowid,id,principal,request,engine,decoded_duration_ms,status,lane_slot,deadline_at_ms,failure,output,ended_at_ms,objects_linked,objects_ended,origin,json_extract(admission,'$.account.provider'),EXISTS(SELECT 1 FROM tool_jobs WHERE job_id=jobs.id),budget_request_id";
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
}

/// The lane owns scheduling, not engine execution. A runner's barrier observes
/// all calls to `run` already dispatched, returning the ids still paused once
/// every other dispatched call has ended. The lane then joins the ended tasks
/// so their final writes are complete before the barrier returns to its caller.
/// Dispatch reserves capacity but keeps the job queued. Before sending, the
/// runner persists its attempt start and calls `start_in_transaction` in that
/// same transaction so running always implies a recoverable attempt.
#[async_trait]
pub trait JobRunner: Send + Sync {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure>;
    /// Tool jobs cannot use the ordinary runner path, which uses module routing.
    async fn run_tool(&self, _job: RunJob, _task: &ToolJobTask) -> Result<JobOutput, Failure> {
        Err(failure("call_closed"))
    }
    async fn settle(&self, dispatched: &[String]) -> Vec<String>;
    /// Jobs has removed this job's task from its task set and awaited it, so
    /// no later barrier call can name the job again.
    fn joined(&self, _job: &str) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneHealth {
    pub queued: usize,
    pub running: usize,
}

#[derive(Default)]
struct Health {
    queued: AtomicUsize,
    running: AtomicUsize,
}

struct Task {
    handle: JoinHandle<Result<(), Refusal>>,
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
    estimator: Option<Arc<dyn BatchEstimator>>,
    gate: AsyncMutex<()>,
    lanes: [AsyncMutex<()>; 4],
    health: [Health; 4],
    tasks: Mutex<HashMap<String, Task>>,
    tool_jobs: Arc<ToolJobs>,
    unavailable: Mutex<BTreeSet<String>>,
    sweep: SweepTimer,
    readers: OnceLock<Arc<dyn JobReaders>>,
    stopping: AtomicBool,
}

/// Each instance owns its task handles; the store and clock survive replacement.
#[derive(Clone)]
pub struct Jobs(Arc<Inner>);

#[derive(Clone)]
struct Row {
    seq: i64,
    run: RunJob,
    status: String,
    slot: Option<String>,
    deadline: Option<u64>,
    failure: Option<Failure>,
    output: Option<JobOutput>,
    ended_at: Option<u64>,
    objects_linked: bool,
    objects_ended: bool,
    tool_job: bool,
}

impl Row {
    fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let request: String = row.get(3)?;
        let engine: String = row.get(4)?;
        let failure: Option<String> = row.get(9)?;
        let output: Option<String> = row.get(10)?;
        let parse = |error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        };
        let engine: Engine = serde_json::from_str(&engine).map_err(parse)?;
        let account_provider = row
            .get::<_, Option<String>>(15)?
            .unwrap_or_else(|| engine.provider.clone());
        Ok(Self {
            seq: row.get(0)?,
            run: RunJob {
                job_id: row.get(1)?,
                principal: row.get(2)?,
                request: serde_json::from_str(&request).map_err(parse)?,
                engine,
                account_provider,
                decoded_duration_ms: read_optional_u64(row, 5)?,
                origin: row
                    .get::<_, Option<String>>(14)?
                    .map(|_| JobOrigin::OperatorEval),
                budget_request_id: row.get(17)?,
            },
            status: row.get(6)?,
            slot: row.get(7)?,
            deadline: read_optional_u64(row, 8)?,
            failure: failure
                .map(|value| serde_json::from_str(&value))
                .transpose()
                .map_err(parse)?,
            output: output
                .map(|value| serde_json::from_str(&value))
                .transpose()
                .map_err(parse)?,
            ended_at: read_optional_u64(row, 11)?,
            objects_linked: row.get(12)?,
            objects_ended: row.get(13)?,
            tool_job: row.get(16)?,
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
            estimator: None,
            gate: AsyncMutex::new(()),
            lanes: std::array::from_fn(|_| AsyncMutex::new(())),
            health: std::array::from_fn(|_| Health::default()),
            tasks: Mutex::default(),
            tool_jobs: Arc::default(),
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

    /// Health never acquires the store, admission gate or a lane lock.
    pub fn health(&self, kind: &Kind) -> Option<LaneHealth> {
        let health = &self.0.health[index(kind)?];
        Some(LaneHealth {
            queued: health.queued.load(Ordering::Acquire),
            running: health.running.load(Ordering::Acquire),
        })
    }

    fn select_rows(&self, scope: &str, params: impl Params) -> Result<Vec<Row>, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        let mut statement = store
            .connection()
            .prepare_cached(&format!(
                "SELECT {ROW_COLUMNS} FROM jobs {scope} ORDER BY rowid"
            ))
            .map_err(db)?;
        let rows = statement
            .query_map(params, Row::decode)
            .map_err(db)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db)?;
        Ok(rows)
    }

    fn select_one(&self, predicate: &str, params: impl Params) -> Result<Option<Row>, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        let mut statement = store
            .connection()
            .prepare_cached(&format!("SELECT {ROW_COLUMNS} FROM jobs WHERE {predicate}"))
            .map_err(db)?;
        statement
            .query_row(params, Row::decode)
            .optional()
            .map_err(db)
    }

    fn live_rows(&self) -> Result<Vec<Row>, Refusal> {
        self.select_rows("WHERE status IN ('queued','running')", [])
    }

    fn pending_objects(&self) -> Result<Vec<Row>, Refusal> {
        // A job can reach a terminal status before object retention is synced.
        // Scan the pending-only index: SQLite can otherwise scan all jobs to avoid sorting by rowid.
        self.select_rows(
            "INDEXED BY jobs_pending_objects
             WHERE objects_linked=0 OR (ended_at_ms IS NOT NULL AND objects_ended=0)",
            [],
        )
    }

    fn lookup(&self, principal: &str, id: &str) -> Result<Row, Refusal> {
        self.select_one("id=?1 AND principal=?2", [id, principal])?
            .ok_or_else(|| refusal("unknown_job", false))
    }

    fn refresh(&self) -> Result<(), Refusal> {
        let rows = self.live_rows()?;
        for (index, health) in self.0.health.iter().enumerate() {
            health.queued.store(
                rows.iter()
                    .filter(|row| {
                        self::index(&row.run.request.kind) == Some(index) && row.status == "queued"
                    })
                    .count(),
                Ordering::Release,
            );
            health.running.store(
                rows.iter()
                    .filter(|row| {
                        self::index(&row.run.request.kind) == Some(index) && row.status == "running"
                    })
                    .count(),
                Ordering::Release,
            );
        }
        Ok(())
    }

    fn interactive(&self, row: &Row) -> bool {
        // Reference evaluation must leave the reserved interactive slot free
        // even when its clips are short enough to qualify as phone work.
        row.run.request.kind == Kind::Transcribe
            && row.run.origin.is_none()
            && row.run.decoded_duration_ms.is_some_and(|duration| {
                u128::from(duration) <= u128::from(self.0.options.interactive_max_s) * 1_000
            })
    }

    fn slot(&self, row: &Row, rows: &[Row]) -> Option<&'static str> {
        let running: Vec<_> = rows
            .iter()
            .filter(|other| {
                matches!(other.status.as_str(), "queued" | "running")
                    && other.slot.is_some()
                    && other.run.request.kind == row.run.request.kind
            })
            .collect();
        if row.run.request.kind != Kind::Transcribe {
            return running.is_empty().then_some("single");
        }
        if self.interactive(row)
            && !running
                .iter()
                .any(|row| row.slot.as_deref() == Some("interactive"))
        {
            return Some("interactive");
        }
        (running
            .iter()
            .filter(|row| row.slot.as_deref() == Some("long"))
            .count()
            < self.0.options.transcribe_concurrency)
            .then_some("long")
    }

    /// The provider a remote send is counted and capped under. Caps are keyed by
    /// the provider the engine is declared and admitted under (a vault account
    /// provider such as `openai-platform`), which is what a person sees and
    /// configures, not the catalog provider stored on the engine. A tool job
    /// keeps no admission in its row, so its row falls back to the catalog
    /// provider; the in-memory registration holds the provider it was admitted
    /// under, the same one dispatch sends it under.
    fn send_provider(&self, row: &Row) -> String {
        row.tool_job
            .then(|| self.0.tool_jobs.account_provider(&row.run.job_id))
            .flatten()
            .unwrap_or_else(|| row.run.account_provider.clone())
    }

    fn rate_due(&self, row: &Row, now: u64) -> Result<Option<u64>, Refusal> {
        if row.run.engine.local {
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

    async fn sync_objects(&self, row: &Row) -> Result<(), Refusal> {
        if !row.objects_linked {
            for (_, value) in validate::media(&row.run.request) {
                if let Some(id) = &value.object_id {
                    self.0
                        .objects
                        .reference_for_job(&row.run.principal, id, &row.run.job_id)
                        .await?;
                }
            }
            self.0
                .store
                .lock()
                .map_err(|_| storage())?
                .connection()
                .execute(
                    "UPDATE jobs SET objects_linked=1 WHERE id=?1",
                    [&row.run.job_id],
                )
                .map_err(db)?;
        }
        if let Some(ended_at) = row.ended_at.filter(|_| !row.objects_ended) {
            let output = row.output.as_ref().map(output_objects).unwrap_or_default();
            for object in &output {
                self.0
                    .objects
                    .reference_for_job(&row.run.principal, object, &row.run.job_id)
                    .await?;
            }
            if !output.is_empty() && self.output_unread(row)? {
                self.0
                    .objects
                    .job_ended_except(&row.run.job_id, ended_at, &output)
                    .await?;
            } else {
                self.0.objects.job_ended(&row.run.job_id, ended_at).await?;
            }
            self.0
                .store
                .lock()
                .map_err(|_| storage())?
                .connection()
                .execute(
                    "UPDATE jobs SET objects_ended=1 WHERE id=?1",
                    [&row.run.job_id],
                )
                .map_err(db)?;
        }
        Ok(())
    }

    /// Whether the media task behind this job still has to hand its result on.
    fn output_unread(&self, row: &Row) -> Result<bool, Refusal> {
        let Some(readers) = self.0.readers.get().filter(|_| row.tool_job) else {
            return Ok(false);
        };
        let store = self.0.store.lock().map_err(|_| storage())?;
        let unread = readers.unread(store.connection())?;
        Ok(unread.contains(&row.run.request.client_job_id))
    }

    /// Builds that closed every reference at the job's end left results of
    /// unfinished media tasks to expire before the task could hand them on.
    async fn reopen_unread_outputs(&self) -> Result<(), Refusal> {
        let Some(readers) = self.0.readers.get() else {
            return Ok(());
        };
        let unread = {
            let store = self.0.store.lock().map_err(|_| storage())?;
            readers.unread(store.connection())?
        };
        for client_job_id in unread {
            let row = self.select_one(
                "principal=?1 AND client_job_id=?2",
                [TOOL_PRINCIPAL, client_job_id.as_str()],
            )?;
            let Some(row) = row.filter(|row| row.tool_job) else {
                continue;
            };
            let output = row.output.as_ref().map(output_objects).unwrap_or_default();
            if !output.is_empty() {
                self.0
                    .objects
                    .reopen_for_job(&row.run.job_id, &output)
                    .await?;
            }
        }
        Ok(())
    }

    async fn stop_task(&self, id: &str) -> Result<(), Refusal> {
        let task = self.0.tasks.lock().map_err(|_| storage())?.remove(id);
        if let Some(task) = task {
            task.handle.abort();
            let joined = task.handle.await;
            self.joined(id);
            if let Err(error) = joined {
                if !error.is_cancelled() {
                    return Err(storage());
                }
            }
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
        let now = self.0.clock.now_ms();
        let changed = {
            let call = self.0.tool_jobs.call(id);
            let _close = call.as_deref().map(ToolCall::lock).transpose()?;
            let store = self.0.store.lock().map_err(|_| storage())?;
            store.connection().execute("UPDATE jobs SET status=?2,failure=?3,output=?4,ended_at_ms=?5 WHERE id=?1 AND status IN ('queued','running')", params![id, status, failure.map(|failure| serde_json::to_string(&failure)).transpose().map_err(|_| storage())?, output.map(|output| serde_json::to_string(&output)).transpose().map_err(|_| storage())?, i64::try_from(now).map_err(|_| storage())?]).map_err(db)? != 0
        };
        if changed {
            self.0.tool_jobs.finish(id, now);
            self.release_unused_budget(id).await?;
            self.refresh()?;
            if let Some(row) = self.select_one("id=?1", [id])? {
                if let Some(failure) = &row.failure {
                    super::log_failure(
                        id,
                        &row.run.principal,
                        &row.run.request,
                        &row.run.engine,
                        failure,
                    );
                }
                self.sync_objects(&row).await?;
            }
        }
        Ok(changed)
    }

    /// First terminal status wins, including a cancel that beats the runner's reply.
    pub async fn finish(
        &self,
        id: &str,
        outcome: Result<JobOutput, Failure>,
    ) -> Result<(), Refusal> {
        let _gate = self.0.gate.lock().await;
        let row = self
            .select_one("id=?1", [id])?
            .ok_or_else(|| refusal("unknown_job", false))?;
        if !matches!(row.status.as_str(), "queued" | "running") {
            // Atomic accounting may already have fixed the outcome. Complete
            // object retention and schedule the next job without repeating that write.
            self.0.tool_jobs.finish(id, self.0.clock.now_ms());
            self.release_unused_budget(id).await?;
            self.sync_objects(&row).await?;
            self.refresh()?;
            drop(_gate);
            self.dispatch().await?;
            return Ok(());
        }
        match outcome {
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
        self.dispatch().await?;
        Ok(())
    }

    fn joined(&self, id: &str) {
        if let Some(runner) = &self.0.runner {
            runner.joined(id);
        }
    }

    async fn release_unused_budget(&self, id: &str) -> Result<(), Refusal> {
        if !self.0.budget.enabled() {
            return Ok(());
        }
        let hold: Option<String> = {
            let store = self.0.store.lock().map_err(|_| storage())?;
            store
                .connection()
                .query_row(
                    "SELECT budget_hold_id FROM jobs WHERE id=?1 AND budget_hold_id IS NOT NULL
                 AND status NOT IN ('queued','running')",
                    [id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(db)?
        };
        if let Some(hold) = hold {
            if self.0.budget.release(&hold).await.is_ok() {
                self.0
                    .store
                    .lock()
                    .map_err(|_| storage())?
                    .connection()
                    .execute(
                        "UPDATE jobs SET budget_hold_id=NULL WHERE id=?1 AND budget_hold_id=?2",
                        (id, &hold),
                    )
                    .map_err(db)?;
            } else {
                self.0
                    .next_budget_release_ms
                    .lock()
                    .map_err(|_| storage())?
                    .get_or_insert_with(|| {
                        self.0
                            .clock
                            .now_ms()
                            .saturating_add(BUDGET_RELEASE_RETRY_MS)
                    });
            }
        }
        Ok(())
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
            let _gate = self.0.gate.lock().await;
            if self.0.stopping.load(Ordering::Acquire) {
                return Ok(0);
            }
            for row in self.pending_objects()? {
                self.sync_objects(&row).await?;
            }
            let now = self.0.clock.now_ms();
            for row in self.select_rows(
                "WHERE status IN ('queued','running') AND deadline_at_ms<=?1",
                [i64::try_from(now).unwrap_or(i64::MAX)],
            )? {
                self.terminal(
                    &row.run.job_id,
                    "failed",
                    Some(failure("deadline_exceeded")),
                    None,
                )
                .await?;
                self.stop_task(&row.run.job_id).await?;
            }
            let Some(runner) = &self.0.runner else {
                return Ok(0);
            };
            let mut queued = self.select_rows("WHERE status='queued' AND lane_slot IS NULL", [])?;
            queued.sort_by_key(|row| (!self.interactive(row), row.seq));
            let mut started = 0;
            for mut row in queued {
                if self
                    .0
                    .unavailable
                    .lock()
                    .map_err(|_| storage())?
                    .contains(&row.run.request.model)
                {
                    continue;
                }
                let _lane = self.0.lanes[index(&row.run.request.kind).ok_or_else(storage)?]
                    .lock()
                    .await;
                let Some(slot) = self.slot(
                    &row,
                    &self.select_rows(
                        "WHERE status IN ('queued','running') AND lane_slot IS NOT NULL",
                        [],
                    )?,
                ) else {
                    continue;
                };
                if self.rate_due(&row, now)?.is_some() {
                    continue;
                }
                let tool_task = if row.tool_job {
                    let Some((task, provider)) = self.0.tool_jobs.attempt(&row.run.job_id) else {
                        self.terminal(&row.run.job_id, "cancelled", None, None)
                            .await?;
                        continue;
                    };
                    // The registration that rate_due read is the one the
                    // attempt sends under, so the cap and the send agree.
                    row.run.account_provider = provider;
                    Some(task)
                } else {
                    None
                };
                let reserve = || {
                    let mut store = self.0.store.lock().map_err(|_| storage())?;
                    let tx = store.transaction().map_err(db)?;
                    tx.execute(
                        "UPDATE jobs SET lane_slot=?2 WHERE id=?1 AND status='queued'",
                        params![row.run.job_id, slot],
                    )
                    .map_err(db)?;
                    if !row.run.engine.local {
                        expire_sends(&tx, now)?;
                        tx.execute(
                            "INSERT INTO job_provider_sends(provider,sent_at_ms) VALUES (?1,?2)",
                            params![
                                row.run.account_provider,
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
                self.refresh()?;
                let service = self.clone();
                let runner = runner.clone();
                let id = row.run.job_id.clone();
                let task_id = id.clone();
                let handle = tokio::spawn(async move {
                    let outcome = match &tool_task {
                        Some(task) => runner.run_tool(row.run, task).await,
                        None => runner.run(row.run).await,
                    };
                    let finished = service.finish(&id, outcome).await;
                    drop(tool_task);
                    finished
                });
                self.0
                    .tasks
                    .lock()
                    .map_err(|_| storage())?
                    .insert(task_id, Task { handle });
                started += 1;
            }
            Ok(started)
        })
    }
}

#[async_trait]
impl AdmissionWork for Jobs {
    async fn admission_state(&self, job_id: &str) -> Result<AdmissionState, Refusal> {
        let store = self.0.store.lock().map_err(|_| storage())?;
        let status: Option<String> = store
            .connection()
            .query_row("SELECT status FROM jobs WHERE id=?1", [job_id], |row| {
                row.get(0)
            })
            .optional()
            .map_err(db)?;
        Ok(match status.as_deref() {
            None => AdmissionState::Missing,
            Some("queued") => AdmissionState::Queued,
            Some("running") => AdmissionState::Running,
            Some(_) => AdmissionState::Terminal,
        })
    }

    async fn fail_admission(&self, job_id: &str, failure: Failure) -> Result<(), Refusal> {
        let _gate = self.0.gate.lock().await;
        if self.terminal(job_id, "failed", Some(failure), None).await? {
            self.stop_task(job_id).await?;
        }
        // Routing settles before the job scheduler, so do not dispatch from a
        // lapse callback while other expired admissions still need to be stopped.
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
        let store = self.0.store.lock().map_err(|_| storage())?;
        let row: Option<(String, String, Option<String>)> = store
            .connection()
            .query_row(
                "SELECT id,status,failure FROM jobs WHERE principal=?1 AND client_job_id=?2
                   AND EXISTS (SELECT 1 FROM tool_jobs WHERE job_id=jobs.id)",
                params![TOOL_PRINCIPAL, client_job_id.to_string()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(db)?;
        row.map(|(id, status, failure)| {
            let mut answer = StatusAnswer::new(JobStatus::new(status));
            answer.failure = failure
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| storage())?;
            Ok((id, answer))
        })
        .transpose()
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
        Ok(self
            .select_rows(
                "WHERE id IN (SELECT job_id FROM tool_jobs WHERE call_id=?1)",
                [call_id],
            )?
            .into_iter()
            .map(|row| {
                let mut status = StatusAnswer::new(JobStatus::new(row.status));
                status.failure = row.failure;
                (row.run.job_id, status)
            })
            .collect())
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
            result = self.release_unused_budget(id).await.and(result);
        }
        result?;
        self.refresh()?;
        drop(gate);
        self.dispatch().await?;
        Ok(())
    }

    async fn submit_request(
        &self,
        principal: &str,
        request: SubmitRequest,
        pinned: Option<&EvaluationSubmission>,
        caller_device: Option<UsageDevice>,
        tool: Option<(&Arc<ToolCall>, &EngineBinding)>,
        attribution: Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        let gate = self.0.gate.lock().await;
        validate::shape(&request)?;
        if let Some(row) = self.select_one(
            "principal=?1 AND client_job_id=?2",
            [principal, request.client_job_id.as_str()],
        )? {
            if tool.is_some() {
                return Err(field_error("client_job_id_reuse", "client_job_id"));
            }
            if pinned.is_none() && row.run.origin.is_some() {
                return Err(field_error("invalid_params", "decision_id"));
            }
            if let Some(field) = [
                "kind",
                "input",
                "model",
                "decision_id",
                "deadline_ms",
                "agent_id",
            ]
            .into_iter()
            .find(|field| {
                serde_json::to_value(&row.run.request).unwrap()[field]
                    != serde_json::to_value(&request).unwrap()[field]
            }) {
                return Err(field_error("client_job_id_reuse", field));
            }
            return Ok(SubmitAnswer::new(row.run.job_id));
        }
        let engines = self.0.engines.read().map_err(|_| storage())?.clone();
        if let Some((_, chosen)) = tool {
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
        let binding = validate::matching(&request, &engines)?;
        let engine = binding.engine;
        if pinned.is_some_and(|pin| {
            pin.provider != binding.account_provider || pin.model != engine.model || engine.local
        }) {
            return Err(field_error("invalid_params", "model"));
        }
        validate::limits(&request, &engine)?;
        let mut decoded_duration_ms = None;
        for (field, value) in validate::media(&request) {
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
            if request.kind == Kind::Transcribe {
                decoded_duration_ms = Some(
                    audio::duration_ms(bytes, &value.mime)
                        .ok_or_else(|| field_error("invalid_params", "input.audio"))?,
                );
            }
        }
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
        // The operator starts an evaluation by hand on their own recordings, to
        // compare cloud engines, so its jobs ignore the person's audio setting.
        // Only the evaluator can pin an engine; no wire request can.
        if pinned.is_none() {
            self.0.options.privacy.check(&request.kind, engine.local)?;
        }
        if self.0.stopping.load(Ordering::Acquire) {
            return Err(refusal("lane_paused", true));
        }
        if self
            .select_rows("WHERE status='queued'", [])?
            .iter()
            .filter(|row| row.run.request.kind == request.kind)
            .count()
            >= self.0.options.queue_depth
        {
            let mut error = refusal("queue_full", true);
            error.detail.retry_after_ms = Some(self.0.options.queue_full_retry_ms);
            return Err(error);
        }
        let budget = &self.0.budget;
        let mut id = uuid::Uuid::new_v4().to_string();
        let mut budget_id = tool
            .and_then(|(call, _)| call.budget_request_id())
            .map(str::to_owned);
        let mut reservation = None;
        if budget_id.is_none() && !engine.local && budget.enabled() {
            // Remove this tool-only check when the synchronous image handler switches to task-owned spend.
            if let Some((call, _)) = tool {
                call.while_open(|| Ok(()))?;
            }
            let key = PendingKey::new(
                "media.submit",
                principal,
                &request.client_job_id,
                &request,
                &attribution,
            )?;
            let retained = {
                let store = self.0.store.lock().map_err(|_| storage())?;
                pending_budget::expire(&store, self.0.clock.now_ms())?;
                key.load(&store)?
            };
            let had_pending = retained.is_some();
            let estimate = self.0.estimator.as_ref().map_or(Ok(None), |source| {
                source.estimate(&engine, &request, decoded_duration_ms)
            })?;
            let (request_id, estimate) = if let Some(pending) = retained {
                let first = pending.first_estimate(estimate);
                id = pending.job_id.ok_or_else(storage)?;
                (pending.request_id, first)
            } else {
                (budget::mint_request_id(), estimate)
            };
            let verdict = budget
                .check(attribution.request(
                    request_id.clone(),
                    estimate,
                    request.decision_id.clone(),
                ))
                .await;
            if let Ok(Approval::Allowed(Some(hold))) = &verdict {
                reservation = Some(budget.reservation(Some(hold.clone())));
            }
            let now = self.0.clock.now_ms();
            {
                let store = self.0.store.lock().map_err(|_| storage())?;
                if matches!(&verdict, Err(budget::CheckRefusal::Limit(limit)) if limit.card_id.is_some())
                {
                    key.remember(&store, Some(&id), &request_id, estimate, now)?;
                } else if had_pending {
                    // A resolved card has been used. A later refusal must not
                    // tie the caller to the old decision after the period resets.
                    key.forget(&store)?;
                }
            }
            if matches!(
                verdict.map_err(|limit| budget::refusal(&limit, now))?,
                Approval::Allowed(_)
            ) {
                budget_id = Some(request_id);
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
        let admission = match admit.await {
            Ok(admission) => admission,
            Err(error) => {
                if let Some(reservation) = reservation {
                    reservation.release().await;
                }
                return Err(error);
            }
        };
        let now = self.0.clock.now_ms();
        let deadline = request
            .deadline_ms
            .map(|duration| i64::try_from(now.saturating_add(duration)).unwrap_or(i64::MAX));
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
            let hold_id = reservation.as_ref().and_then(budget::Reservation::id);
            tx.execute("INSERT INTO jobs(id,principal,client_job_id,request,engine,decoded_duration_ms,accepted_at_ms,deadline_at_ms,status,admission,objects_linked,origin,caller_device,budget_request_id,budget_hold_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'queued',?9,1,?10,?11,?12,?13)", params![id, principal, request.client_job_id, serde_json::to_string(&request).map_err(|_| storage())?, serde_json::to_string(&engine).map_err(|_| storage())?, decoded_duration, accepted_at, deadline, durable_admission.map(serde_json::to_string).transpose().map_err(|_| storage())?, pinned.map(|_| "operator_eval"), caller_device.as_ref().map(serde_json::to_string).transpose().map_err(|_| storage())?, budget_id, hold_id]).map_err(db)?;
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
        let persisted = if let Some((call, _)) = tool {
            call.while_open(persist)
        } else {
            persist()
        };
        if let Err(error) = persisted {
            if let Some(reservation) = reservation {
                reservation.release().await;
            }
            if let Some(admission) = admission {
                // No job survived the refusal, but routing already allocated a
                // pin. Routing owns delivery retries under this stable event id.
                let release = release_request(&admission.admission.id, now);
                if let Some((call, _)) = tool {
                    let _ = call.routing().enqueue_release(release);
                } else {
                    let _ = self.0.routing.account_observe(release).await;
                }
            }
            return Err(error);
        }
        if let Some(reservation) = reservation {
            reservation.commit();
        }
        // Persistence is the acceptance boundary. A subsequent lifecycle failure
        // must not become a submit refusal, which promises that nothing was written.
        let _ = self.refresh();
        drop(gate);
        // An execution failure after acceptance belongs to the job, never to a
        // submit refusal which would falsely promise that nothing was persisted.
        let _ = self.dispatch().await;
        Ok(SubmitAnswer::new(id))
    }
}

#[async_trait]
impl JobService for Jobs {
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
            Some(device),
            None,
            Attribution::default(),
        )
        .await
    }

    async fn submit_from_route(
        &self,
        principal: &str,
        request: SubmitRequest,
        device: Option<UsageDevice>,
        budget: Attribution,
    ) -> Result<SubmitAnswer, Refusal> {
        self.submit_request(principal, request, None, device, None, budget)
            .await
    }

    async fn submit_evaluation(
        &self,
        principal: &str,
        submission: EvaluationSubmission,
    ) -> Result<SubmitAnswer, Refusal> {
        if submission.input.audio.object_id.is_none()
            || submission.origin != JobOrigin::OperatorEval
        {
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
        let row = self.lookup(principal, &request.job_id)?;
        let mut answer = StatusAnswer::new(JobStatus::new(row.status));
        answer.failure = row.failure;
        Ok(answer)
    }

    async fn result(&self, principal: &str, request: ResultRequest) -> Result<JobOutput, Refusal> {
        let row = self.lookup(principal, &request.job_id)?;
        if row.status == "done" {
            let output = row.output.ok_or_else(storage)?;
            let objects = output_objects(&output);
            if !objects.is_empty() {
                self.0.objects.result_fetched(&objects).await?;
            }
            return Ok(output);
        }
        Err(member(
            refusal(
                "job_not_done",
                matches!(row.status.as_str(), "queued" | "running"),
            ),
            "status",
            json!(row.status),
        ))
    }

    async fn cancel(
        &self,
        principal: &str,
        request: CancelRequest,
    ) -> Result<CancelAnswer, Refusal> {
        let _gate = self.0.gate.lock().await;
        let row = self.lookup(principal, &request.job_id)?;
        let changed = self
            .terminal(&request.job_id, "cancelled", None, None)
            .await?;
        if changed {
            self.stop_task(&request.job_id).await?;
        }
        drop(_gate);
        let _ = self.dispatch().await;
        Ok(CancelAnswer::new(if changed {
            JobStatus::Cancelled
        } else {
            JobStatus::new(row.status)
        }))
    }

    async fn startup(&self) -> Result<(), Refusal> {
        let _gate = self.0.gate.lock().await;
        if self.0.budget.enabled() {
            {
                let store = self.0.store.lock().map_err(|_| storage())?;
                pending_budget::expire(&store, self.0.clock.now_ms())?;
            }
            self.release_terminal_holds().await?;
        }
        for row in self.select_rows(
            "WHERE status='running' OR (status='queued' AND id IN (SELECT job_id FROM tool_jobs))",
            [],
        )? {
            self.terminal(
                &row.run.job_id,
                "failed",
                Some(failure("module_restarted")),
                None,
            )
            .await?;
        }
        // A reservation is instance-local until an attempt start commits. A
        // replacement instance may dispatch that still-queued work again.
        self.0
            .store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .execute("UPDATE jobs SET lane_slot=NULL WHERE status='queued'", [])
            .map_err(db)?;
        for row in self.pending_objects()? {
            self.sync_objects(&row).await?;
        }
        self.reopen_unread_outputs().await?;
        self.refresh()
    }

    async fn settle(&self) -> Result<(), Refusal> {
        loop {
            let started = self.dispatch().await?;
            let dispatched = self
                .0
                .tasks
                .lock()
                .map_err(|_| storage())?
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            let paused = if let Some(runner) = &self.0.runner {
                runner.settle(&dispatched).await
            } else {
                vec![]
            };
            let finished: Vec<_> = {
                let mut tasks = self.0.tasks.lock().map_err(|_| storage())?;
                let ids: Vec<_> = dispatched
                    .into_iter()
                    .filter(|id| !paused.contains(id))
                    .collect();
                ids.into_iter()
                    .filter_map(|id| tasks.remove(&id).map(|task| (id, task)))
                    .collect()
            };
            let ended = finished.len();
            for (id, task) in finished {
                let joined = task.handle.await;
                self.joined(&id);
                joined.map_err(|_| storage())??;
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
        let rows = self.live_rows()?;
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
            if self.0.budget.enabled() {
                let _gate = self.0.gate.lock().await;
                {
                    let store = self.0.store.lock().map_err(|_| storage())?;
                    pending_budget::expire(&store, now_ms)?;
                }
                let retry = {
                    let mut due = self
                        .0
                        .next_budget_release_ms
                        .lock()
                        .map_err(|_| storage())?;
                    due.take_if(|due| *due <= now_ms).is_some()
                };
                if retry {
                    self.release_terminal_holds().await?;
                }
            }
            self.dispatch().await?;
            self.sweep_if_due(now_ms).await?;
        }
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), Refusal> {
        let gate = self.0.gate.lock().await;
        self.0.stopping.store(true, Ordering::Release);
        let tasks = std::mem::take(&mut *self.0.tasks.lock().map_err(|_| storage())?);
        for task in tasks.values() {
            task.handle.abort();
        }
        drop(gate);
        for (id, task) in tasks {
            let joined = task.handle.await;
            self.joined(&id);
            if let Err(error) = joined {
                if !error.is_cancelled() {
                    return Err(storage());
                }
            }
        }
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
pub(super) fn db(_: rusqlite::Error) -> Refusal {
    storage()
}
fn failure(code: &str) -> Failure {
    Failure::new(code.into(), RefusalClass::Transient, code.replace('_', " "))
}

#[cfg(test)]
mod tests;
