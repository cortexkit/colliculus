use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
};

use colliculus_core::{
    budget::Hold,
    jobs::JobReaders,
    store::{sqlite_refusal, Migration, Store, Void},
    usage::trials,
};
use cortexkit_role_budget::{OutputFacts, VerdictRequest};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::JobInput,
};
use cortexkit_role_routing::select_media::SelectMediaRequest;
use rusqlite::{Connection, Params};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use subc_protocol::scope::ScopeSelector;

use super::{admission::Subject, codes::Code, restart, start_image, transcribe, MediaKind};
use crate::service::lifecycle::DATABASE_DAMAGED;

pub(in crate::service) const MIGRATIONS: &[Migration] = &[
    Migration {
        module: "media_tasks",
        version: 1,
        sql: "CREATE TABLE media_tasks (
        id TEXT PRIMARY KEY NOT NULL,
        revision INTEGER NOT NULL,
        record TEXT NOT NULL
    );",
    },
    // When a task has to be looked at next. SQLite takes it from the record, so a
    // version that doesn't know the column can't leave a wrong time in it: a record
    // without the time counts as due at once. A record that isn't JSON never runs.
    Migration {
        module: "media_tasks",
        version: 2,
        sql: "ALTER TABLE media_tasks ADD COLUMN due_at_ms INTEGER GENERATED ALWAYS AS (
            CASE WHEN json_valid(record)
                THEN ifnull(json_extract(record, '$.due_at_ms'), 0) END
        ) VIRTUAL;
        CREATE INDEX media_tasks_due ON media_tasks(due_at_ms, id);",
    },
];
/// The due time of a task that only the end of its job moves on.
const NEVER: u64 = i64::MAX as u64;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Checking,
    Aborted,
    Unresolved,
    Accepted,
    WaitingApproval,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum TrackerWait {
    FirstSilence,
    SwitchedOff,
    OffThenSilent,
    Silent,
}

impl TrackerWait {
    fn delay(self) -> Option<TrackerDelay> {
        match self {
            Self::FirstSilence => None,
            Self::SwitchedOff | Self::OffThenSilent => Some(TrackerDelay::SwitchedOff),
            Self::Silent => Some(TrackerDelay::Silent),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TrackerDelay {
    SwitchedOff,
    Silent,
}

impl TrackerDelay {
    pub fn message(self) -> &'static str {
        match self {
            Self::SwitchedOff => "Waiting for Spending Tracker. It's switched off: switch it on, or remove it, and this goes on.",
            Self::Silent => "Waiting for Spending Tracker, which isn't answering. This goes on when it does.",
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Self::SwitchedOff => "switched_off",
            Self::Silent => "silent",
        }
    }
}

fn read_tracker_wait<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<TrackerWait>, D::Error> {
    // A newer notice state must not keep an older module from running the order.
    Ok(serde_json::from_value(Value::deserialize(deserializer)?).ok())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum Input {
    Job(JobInput),
    Transcription(transcribe::Input),
    VideoFromImage(start_image::Input),
}

impl Status {
    pub fn visible(self) -> bool {
        !matches!(self, Self::Checking | Self::Aborted | Self::Unresolved)
    }

    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }

    /// Whether a Fonso still waits for what it ordered.
    fn open(self) -> bool {
        self == Self::Checking || (self.visible() && !self.terminal())
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Task {
    /// See [`mint_task_id`].
    pub id: String,
    #[serde(skip)]
    pub revision: i64,
    pub owner: Subject,
    pub kind: MediaKind,
    pub provider: String,
    pub model: String,
    pub input: Option<Input>,
    pub count: u64,
    pub priced: bool,
    /// Keep the stored request readable by older versions of Voice and Media.
    /// Use `verdict_question` when sending it to Spending Tracker.
    pub verdict_request: Option<VerdictRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_facts: Option<OutputFacts>,
    pub status: Status,
    pub card_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_owner: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "read_tracker_wait"
    )]
    pub tracker_wait: Option<TrackerWait>,
    pub hold_id: Option<Hold>,
    pub release_sent: bool,
    pub open_attempted: bool,
    pub visible_at_ms: Option<u64>,
    pub next_reask_at_ms: Option<u64>,
    pub terminal_at_ms: Option<u64>,
    pub effect_acknowledged: bool,
    pub settled_at_ms: Option<u64>,
    pub code: Option<Code>,
    #[serde(default, flatten)]
    pub run: Run,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct Run {
    pub checked: Option<Checked>,
    /// The catalog provider may differ from the routing account selected for the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_provider: Option<String>,
    pub cancel_decided: bool,
    pub gone: bool,
    pub effect_abandoned: bool,
    pub next_effect_at_ms: Option<u64>,
    pub next_run_at_ms: Option<u64>,
    /// A job of this task is under way, and its end moves the task on.
    pub awaiting_job: bool,
    pub started_at_ms: Option<u64>,
    /// When the spending hold of this task runs out, if the hold says so.
    pub hold_expires_at_ms: Option<u64>,
    pub next_cleanup_at_ms: Option<u64>,
    pub reconcile_until_ms: Option<u64>,
    pub next_release_at_ms: Option<u64>,
    /// The task ended while its approval card may still be open. The card is
    /// taken back so nobody approves something that will never be made.
    pub withdraw_card: bool,
    pub next_withdraw_at_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Checked {
    pub request: SelectMediaRequest,
    pub positions: Vec<Position>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Position {
    pub client_job_id: uuid::Uuid,
    pub outcome: Option<PositionOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_context: Option<FailureContext>,
    pub created: Option<String>,
    #[serde(default)]
    pub delivery_retry: Option<Code>,
    /// When handing the finished result on failed for the first time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_failed_at_ms: Option<u64>,
    /// The stored copy of the artifact that this position's job is submitted
    /// with. A refused job leaves it for the next try.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_copy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_copied_at_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PositionOutcome {
    Sealed(String),
    Failed(Code),
    SubmitRefused(String),
    Cancelled,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum FailureContext {
    BudgetOwnerChanged,
    ResultDiskFull,
    #[serde(other)]
    Unknown,
}

const RESULT_NOT_SAVED_DISK_FULL: &str = "The provider answered, but Voice and Media couldn't save the result. The provider has probably charged for it. The disk is full. Ask before you try again.";

impl Task {
    pub fn verdict_question(&self) -> Option<VerdictRequest> {
        let mut question = self.verdict_request.clone()?;
        if let Some(media) = &mut question.media {
            media.output_facts = self.output_facts.clone().map(Box::new);
        }
        Some(question)
    }

    pub fn tracker_delay(&self) -> Option<TrackerDelay> {
        self.tracker_wait
            .filter(|_| self.status == Status::WaitingApproval)?
            .delay()
    }

    pub fn approval_owner(&self) -> &str {
        self.approval_owner
            .as_deref()
            .unwrap_or(colliculus_core::budget::LEGACY_OWNER)
    }

    pub fn set_approval_owner(&mut self, owner: String) {
        self.approval_owner = (owner != colliculus_core::budget::LEGACY_OWNER).then_some(owner);
    }

    pub fn scope(&self) -> &ScopeSelector {
        &self.owner.scope
    }

    pub fn end(&mut self, status: Status, code: Option<Code>, now_ms: u64) {
        // A declined card is already closed.
        let waiting = self.status == Status::WaitingApproval || self.card_id.is_some();
        self.run.withdraw_card |= waiting && code != Some(Code::Declined);
        self.status = status;
        self.card_id = None;
        self.tracker_wait = None;
        self.next_reask_at_ms = None;
        self.input = None;
        self.terminal_at_ms = Some(now_ms);
        self.code = code;
    }

    pub fn settle(&mut self, now_ms: u64) {
        if self.effect_done()
            && (self.hold_id.is_none() || self.release_sent)
            && !self.run.withdraw_card
        {
            self.settled_at_ms.get_or_insert(now_ms);
        }
    }

    pub fn effect_done(&self) -> bool {
        self.effect_acknowledged || self.run.effect_abandoned
    }

    pub fn positions(&self) -> &[Position] {
        self.run
            .checked
            .as_ref()
            .map_or(&[], |checked| &checked.positions)
    }

    pub fn artifact_ids(&self) -> Vec<&str> {
        if self.run.gone {
            return Vec::new();
        }
        self.positions()
            .iter()
            .filter_map(|pos| match pos.outcome.as_ref() {
                Some(PositionOutcome::Sealed(id)) => Some(id.as_str()),
                _ => None,
            })
            .collect()
    }

    pub fn failures(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.positions()
            .iter()
            .filter_map(|pos| match &pos.outcome {
                Some(PositionOutcome::Failed(Code::ResultNotSaved))
                    if pos.failure_context == Some(FailureContext::ResultDiskFull) =>
                {
                    Some((Code::ResultNotSaved.as_str(), RESULT_NOT_SAVED_DISK_FULL))
                }
                Some(PositionOutcome::Failed(code)) => Some((code.as_str(), code.message())),
                Some(PositionOutcome::SubmitRefused(code)) => {
                    let known = Code::known(code).unwrap_or(Code::EngineFailed);
                    Some((code.as_str(), known.message()))
                }
                Some(PositionOutcome::Cancelled) => {
                    Some((Code::Interrupted.as_str(), Code::Interrupted.message()))
                }
                _ => None,
            })
    }

    pub fn failure_reason(&self) -> Option<(&str, &str)> {
        self.code
            .filter(|code| *code != Code::ResultNotSaved)
            .map(|code| (code.as_str(), code.message()))
            .or_else(|| {
                (self.status == Status::Failed)
                    .then(|| self.failures().next())
                    .flatten()
            })
    }

    pub fn reply(&self) -> Value {
        let mut reply = json!({
            "task_id": self.id, "kind": self.kind, "provider": self.provider, "model": self.model,
            "status": self.status,
        });
        if let Some(request) = &self.verdict_request {
            reply["est_cost_nanos"] = json!(request.est_cost_nanos);
            reply["max_cost_nanos"] = json!(request.max_cost_nanos);
        }
        if let Some(card_id) = &self.card_id {
            reply["card_id"] = json!(card_id);
        }
        if let Some(delay) = self.tracker_delay() {
            reply["waiting_for"] = json!("spending_tracker");
            reply["message"] = json!(delay.message());
        } else if let Some((code, message)) = self.failure_reason() {
            reply["code"] = json!(code);
            reply["message"] = json!(message);
        }
        let ids = self.artifact_ids();
        if !ids.is_empty() {
            reply["artifact_ids"] = json!(ids);
        }
        if self.status == Status::Succeeded && self.count > 1 {
            reply["failed_count"] = json!(self.failures().count());
        }
        reply
    }

    pub fn instant_reply(&self) -> Value {
        let mut reply = json!({"task_id": self.id, "status": self.status});
        if let Some(card_id) = &self.card_id {
            reply["card_id"] = json!(card_id);
        }
        reply
    }
}

/// An unfinished task still turns its jobs' results into artifacts, until each
/// position has an outcome. After that it never reads that job again.
pub(super) struct UnfinishedTasks;

impl JobReaders for UnfinishedTasks {
    fn unread(&self, connection: &Connection) -> Result<HashSet<String>, Refusal> {
        let records = connection
            .prepare("SELECT record FROM media_tasks")
            .and_then(|mut statement| {
                statement
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|error| {
                sqlite_refusal(
                    Refusal::new(
                        "task_store_unavailable".into(),
                        "media task store unavailable".into(),
                        RefusalDetail::new(RefusalClass::Transient),
                    ),
                    &error,
                )
            })?;
        // This version never runs a task whose record it can't read.
        Ok(records
            .iter()
            .filter_map(|record| serde_json::from_str::<Task>(record).ok())
            .filter(|task| !task.status.terminal())
            .flat_map(|task| {
                task.positions()
                    .iter()
                    .filter(|position| position.outcome.is_none())
                    .map(|position| position.client_job_id.to_string())
                    .collect::<Vec<_>>()
            })
            .collect())
    }
}

#[derive(Serialize)]
struct Record<'a> {
    #[serde(flatten)]
    task: &'a Task,
    due_at_ms: u64,
}

fn encode(task: &Task) -> Result<String, Code> {
    let record = Record {
        task,
        due_at_ms: restart::due_ms(task).unwrap_or(NEVER).min(NEVER),
    };
    serde_json::to_string(&record).map_err(|_| Code::TaskUnavailable)
}

/// A stored record that this version can't read, so it never runs the task.
pub(super) struct Unreadable;

type Row = (String, Result<Task, Unreadable>);

fn store_error(error: rusqlite::Error) -> Code {
    let refusal = Refusal::new(
        Code::TaskUnavailable.as_str().into(),
        Code::TaskUnavailable.message().into(),
        RefusalDetail::new(RefusalClass::Transient),
    );
    match sqlite_refusal(refusal, &error)
        .detail
        .members
        .get("reason")
        .and_then(Value::as_str)
    {
        Some("disk_full") => Code::DiskFull,
        Some(DATABASE_DAMAGED) => Code::StoreDamaged,
        _ => Code::TaskUnavailable,
    }
}

const DUE: &str = "SELECT due_at_ms, id FROM media_tasks INDEXED BY media_tasks_due
    WHERE due_at_ms <= ?1 ORDER BY due_at_ms, id";
const NEXT_DUE: &str = "SELECT due_at_ms, id FROM media_tasks INDEXED BY media_tasks_due
    WHERE due_at_ms < ?1 ORDER BY due_at_ms, id";

#[derive(Clone)]
pub(super) struct Tasks {
    store: Arc<Mutex<Store>>,
    /// Health must not wait for the store. Update these counts while the store
    /// is still locked so they follow the order of the committed changes.
    orders: Arc<Mutex<Orders>>,
}

#[derive(Default)]
struct Orders {
    open: HashSet<String>,
    waiting_for_tracker: HashMap<String, TrackerDelay>,
}

impl Orders {
    fn note(&mut self, task: &Task) -> Option<TrackerDelay> {
        if task.status.open() {
            self.open.insert(task.id.clone());
        } else {
            self.open.remove(&task.id);
        }
        match task.tracker_delay() {
            Some(delay) => self.waiting_for_tracker.insert(task.id.clone(), delay),
            None => self.waiting_for_tracker.remove(&task.id),
        }
    }
}

impl Tasks {
    pub fn new(store: Arc<Mutex<Store>>) -> Result<Self, Code> {
        store
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .migrate(MIGRATIONS)
            .map_err(store_error)?;
        let tasks = Self {
            store,
            orders: Arc::default(),
        };
        let rows = tasks.read("SELECT id, revision, record FROM media_tasks", [])?;
        {
            let mut orders = tasks.orders();
            for task in rows.into_iter().filter_map(|(_, task)| task.ok()) {
                orders.note(&task);
            }
        }
        Ok(tasks)
    }

    fn orders(&self) -> MutexGuard<'_, Orders> {
        self.orders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn note(&self, task: &Task) {
        let previous = self.orders().note(task);
        match (previous, task.tracker_delay()) {
            (None, Some(delay)) => tracing::warn!(
                task_id = task.id,
                reason = delay.reason(),
                "media order waiting for Spending Tracker"
            ),
            (Some(delay), None) => tracker_wait_ended(&task.id, delay),
            _ => {}
        }
    }

    /// How many orders of Fonsos are open.
    pub fn open_count(&self) -> usize {
        self.orders().open.len()
    }

    pub fn waiting_for_tracker_count(&self) -> usize {
        self.orders().waiting_for_tracker.len()
    }

    pub fn insert(&self, task: &Task) -> Result<(), Code> {
        let record = encode(task)?;
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        store
            .connection()
            .execute(
                "INSERT INTO media_tasks (id, revision, record) VALUES (?1, 0, ?2)",
                (&task.id, record),
            )
            .map_err(store_error)?;
        self.note(task);
        Ok(())
    }

    /// State and its hold/approval fields must change together, even across a restart.
    pub fn save(&self, task: &mut Task) -> Result<bool, Code> {
        let record = encode(task)?;
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        let changed = store.connection().execute(
            "UPDATE media_tasks SET revision = revision + 1, record = ?1 WHERE id = ?2 AND revision = ?3",
            (record, &task.id, task.revision),
        ).map_err(store_error)?;
        if changed == 1 {
            task.revision += 1;
            self.note(task);
        }
        Ok(changed == 1)
    }

    pub fn delete(&self, task: &Task) -> Result<bool, Code> {
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        let count = store
            .connection()
            .execute(
                "DELETE FROM media_tasks WHERE id = ?1 AND revision = ?2",
                (&task.id, task.revision),
            )
            .map_err(store_error)?;
        if count == 1 {
            let mut orders = self.orders();
            orders.open.remove(&task.id);
            if let Some(delay) = orders.waiting_for_tracker.remove(&task.id) {
                tracker_wait_ended(&task.id, delay);
            }
        }
        Ok(count == 1)
    }

    pub fn get(&self, id: &str) -> Result<Option<Task>, Code> {
        self.find(id)?
            .map(|found| found.map_err(|Unreadable| Code::TaskUnavailable))
            .transpose()
    }

    /// `get` for a caller that has to tell a record it can never read from a
    /// store that fails now.
    pub fn find(&self, id: &str) -> Result<Option<Result<Task, Unreadable>>, Code> {
        let found = self.read(
            "SELECT id, revision, record FROM media_tasks WHERE id = ?1",
            [id],
        )?;
        Ok(found.into_iter().next().map(|(_, task)| task))
    }

    pub fn all(&self) -> Result<Vec<Task>, Code> {
        let rows = self.read(
            "SELECT id, revision, record FROM media_tasks ORDER BY id",
            [],
        )?;
        Ok(rows
            .into_iter()
            .filter_map(|(task_id, task)| match task {
                Ok(task) => Some(task),
                // The other tasks can still run. Direct lookups report the error.
                Err(Unreadable) => {
                    tracing::warn!(
                        task_id,
                        code = Code::TaskUnavailable.as_str(),
                        "media task record unreadable"
                    );
                    None
                }
            })
            .collect())
    }

    /// The tasks whose stored time has come, without reading their records.
    pub fn due(&self, now_ms: u64) -> Result<Vec<(u64, String)>, Code> {
        let error = store_error;
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        let mut statement = store.connection().prepare_cached(DUE).map_err(error)?;
        let ids = statement
            .query_map([now_ms.min(NEVER - 1) as i64], |row| {
                let at_ms = u64::try_from(row.get::<_, i64>(0)?).unwrap_or(0);
                Ok((at_ms, row.get(1)?))
            })
            .and_then(Iterator::collect)
            .map_err(error);
        ids
    }

    /// The earliest stored time at which a task has to be looked at. `not_before`
    /// names the time until which a task is left alone, or skips the task entirely.
    pub fn next_due(&self, not_before: impl Fn(&str) -> Option<u64>) -> Result<Option<u64>, Code> {
        let error = store_error;
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        let mut statement = store.connection().prepare_cached(NEXT_DUE).map_err(error)?;
        let mut rows = statement.query([NEVER as i64]).map_err(error)?;
        let mut next: Option<u64> = None;
        while let Some(row) = rows.next().map_err(error)? {
            let stored = u64::try_from(row.get::<_, i64>(0).map_err(error)?).unwrap_or(0);
            // The rows come in the order of their times, so no later one is earlier.
            if next.is_some_and(|next| next <= stored) {
                break;
            }
            let id: String = row.get(1).map_err(error)?;
            if let Some(not_before) = not_before(&id) {
                let due = stored.max(not_before);
                next = Some(next.map_or(due, |next| next.min(due)));
            }
        }
        Ok(next)
    }

    /// Whether the engine is off because its replies can't be read. Without a
    /// provider this asks for any engine of that model.
    pub fn switched_off(&self, provider: Option<&str>, model: &str) -> Result<bool, Code> {
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        trials::switched_off(store.connection(), provider, model).map_err(store_error)
    }

    /// Whether everything unfinished in this store has to end, and why.
    pub fn unfinished_is_void(&self) -> Result<Option<Void>, Code> {
        self.store
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .unfinished_is_void()
            .map_err(store_error)
    }

    fn read(&self, query: &str, params: impl Params) -> Result<Vec<Row>, Code> {
        let error = store_error;
        let store = self.store.lock().map_err(|_| Code::TaskUnavailable)?;
        let mut statement = store.connection().prepare_cached(query).map_err(error)?;
        let rows = statement
            .query_map(params, |row| {
                let (id, revision, record): (_, _, String) =
                    (row.get(0)?, row.get(1)?, row.get(2)?);
                let task = serde_json::from_str::<Task>(&record)
                    .map(|task| Task { revision, ..task })
                    .map_err(|_| Unreadable);
                Ok((id, task))
            })
            .and_then(Iterator::collect)
            .map_err(error);
        rows
    }
}

/// The id of a new task, such as `media-k7x2m9qd`. Models copy it by hand, so it's
/// short and has no characters that look alike. It is also the `request_id` of the
/// task's spending question: Alfonso finds the approval card of a task by it. Eight
/// characters keep it unique for the orders that one computer ever places.
pub(super) fn mint_task_id() -> String {
    const LETTERS: &[u8; 31] = b"23456789abcdefghjkmnpqrstuvwxyz";
    // The first 48 bits of such a UUID are random.
    let mut random = uuid::Uuid::new_v4().as_u128() >> 80;
    let mut id = String::from("media-");
    for _ in 0..8 {
        id.push(char::from(LETTERS[(random % 31) as usize]));
        random /= 31;
    }
    id
}

fn tracker_wait_ended(task_id: &str, delay: TrackerDelay) {
    tracing::info!(
        task_id,
        reason = delay.reason(),
        "media order no longer waiting for Spending Tracker"
    );
}

#[cfg(test)]
mod input_compatibility {
    use cortexkit_role_media::bias::Bias;

    use super::*;

    // The old record format accepts a bare job or a transcription with its
    // artifact facts at the top level.
    #[derive(Deserialize, Serialize)]
    #[serde(untagged)]
    enum OldInput {
        Job(JobInput),
        Transcription(OldTranscription),
    }

    #[derive(Deserialize, Serialize)]
    struct OldTranscription {
        #[serde(flatten)]
        artifact: OldArtifact,
        #[serde(skip_serializing_if = "Option::is_none")]
        language: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bias: Option<Bias>,
    }

    #[derive(Deserialize, Serialize)]
    struct OldArtifact {
        artifact_id: String,
        size: u64,
        sha256: String,
        mime: String,
        duration_ms: u64,
    }

    #[derive(Deserialize, Serialize)]
    struct OldRow {
        input: Option<OldInput>,
    }

    #[test]
    fn media_start_picture_row_is_unreadable_to_the_old_order_reader() {
        let value = json!({
            "video":{"prompt":"A fern", "duration_s":5},
            "start_image":{"artifact_id":"art_example", "size":12,"sha256":"a".repeat(64),"mime":"image/png"},
            "detected_mime":"image/png",
        });
        let input: Input = serde_json::from_value(value.clone()).unwrap();
        assert!(matches!(input, Input::VideoFromImage(_)));
        let encoded = json!({"input": input});
        assert_eq!(encoded["input"], value);
        assert!(serde_json::from_value::<OldRow>(encoded).is_err());

        let old_recording = json!({"artifact_id":"art_example","size":12,"sha256":"b".repeat(64),
            "mime":"audio/wav","duration_ms":500,"language":"en"});
        let input: Input = serde_json::from_value(old_recording.clone()).unwrap();
        assert!(matches!(input, Input::Transcription(_)));
        let old: OldRow = serde_json::from_value(json!({"input": input})).unwrap();
        assert_eq!(serde_json::to_value(old).unwrap()["input"], old_recording);
    }
}
