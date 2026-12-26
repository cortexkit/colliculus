use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

use colliculus_core::{
    jobs::JobReaders,
    store::{Migration, Store},
};
use cortexkit_role_budget::VerdictRequest;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::JobInput,
};
use cortexkit_role_routing::select_media::SelectMediaRequest;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::scope::ScopeSelector;

use super::{admission::Subject, codes::Code, transcribe, MediaKind};

pub(in crate::service) const MIGRATIONS: &[Migration] = &[Migration {
    module: "media_tasks",
    version: 1,
    sql: "CREATE TABLE media_tasks (
        id TEXT PRIMARY KEY NOT NULL,
        revision INTEGER NOT NULL,
        record TEXT NOT NULL
    );",
}];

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

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum Input {
    Job(JobInput),
    Transcription(transcribe::Input),
}

impl Status {
    pub fn visible(self) -> bool {
        !matches!(self, Self::Checking | Self::Aborted | Self::Unresolved)
    }

    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Task {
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
    pub verdict_request: Option<VerdictRequest>,
    pub status: Status,
    pub card_id: Option<String>,
    pub hold_id: Option<String>,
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
    pub cancel_decided: bool,
    pub gone: bool,
    pub effect_abandoned: bool,
    pub next_effect_at_ms: Option<u64>,
    pub next_run_at_ms: Option<u64>,
    pub started_at_ms: Option<u64>,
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
    pub created: Option<String>,
    #[serde(default)]
    pub delivery_retry: Option<Code>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PositionOutcome {
    Sealed(String),
    Failed(Code),
    SubmitRefused(String),
    Cancelled,
}

impl Task {
    pub fn scope(&self) -> &ScopeSelector {
        &self.owner.scope
    }

    pub fn end(&mut self, status: Status, code: Option<Code>, now_ms: u64) {
        // A declined card is already closed.
        let waiting = self.status == Status::WaitingApproval || self.card_id.is_some();
        self.run.withdraw_card |= waiting && code != Some(Code::Declined);
        self.status = status;
        self.card_id = None;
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
                Some(PositionOutcome::Failed(code)) => Some((code.as_str(), code.message())),
                Some(PositionOutcome::SubmitRefused(code)) => {
                    Some((code.as_str(), Code::EngineFailed.message()))
                }
                Some(PositionOutcome::Cancelled) => {
                    Some((Code::Interrupted.as_str(), Code::Interrupted.message()))
                }
                _ => None,
            })
    }

    pub fn failure_reason(&self) -> Option<(&str, &str)> {
        self.code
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
        if let Some((code, message)) = self.failure_reason() {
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
            .map_err(|_| {
                Refusal::new(
                    "task_store_unavailable".into(),
                    "media task store unavailable".into(),
                    RefusalDetail::new(RefusalClass::Transient),
                )
            })?;
        // A task whose record can't be read never runs again.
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

pub(super) struct Tasks(Arc<Mutex<Store>>);

impl Tasks {
    pub fn new(store: Arc<Mutex<Store>>) -> Result<Self, Code> {
        store
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .migrate(MIGRATIONS)
            .map_err(|_| Code::TaskUnavailable)?;
        Ok(Self(store))
    }

    pub fn insert(&self, task: &Task) -> Result<(), Code> {
        let record = serde_json::to_string(task).map_err(|_| Code::TaskUnavailable)?;
        self.0
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .connection()
            .execute(
                "INSERT INTO media_tasks (id, revision, record) VALUES (?1, 0, ?2)",
                (&task.id, record),
            )
            .map_err(|_| Code::TaskUnavailable)?;
        Ok(())
    }

    /// State and its hold/approval fields must change together, even across a restart.
    pub fn save(&self, task: &mut Task) -> Result<bool, Code> {
        let record = serde_json::to_string(task).map_err(|_| Code::TaskUnavailable)?;
        let changed = self.0.lock().map_err(|_| Code::TaskUnavailable)?.connection().execute(
            "UPDATE media_tasks SET revision = revision + 1, record = ?1 WHERE id = ?2 AND revision = ?3",
            (record, &task.id, task.revision),
        ).map_err(|_| Code::TaskUnavailable)?;
        if changed == 1 {
            task.revision += 1;
        }
        Ok(changed == 1)
    }

    pub fn delete(&self, task: &Task) -> Result<bool, Code> {
        let count = self
            .0
            .lock()
            .map_err(|_| Code::TaskUnavailable)?
            .connection()
            .execute(
                "DELETE FROM media_tasks WHERE id = ?1 AND revision = ?2",
                (&task.id, task.revision),
            )
            .map_err(|_| Code::TaskUnavailable)?;
        Ok(count == 1)
    }

    pub fn get(&self, id: &str) -> Result<Option<Task>, Code> {
        Ok(self.read(Some(id))?.pop())
    }

    pub fn all(&self) -> Result<Vec<Task>, Code> {
        self.read(None)
    }

    fn read(&self, id: Option<&str>) -> Result<Vec<Task>, Code> {
        let error = |_| Code::TaskUnavailable;
        let store = self.0.lock().map_err(|_| Code::TaskUnavailable)?;
        let mut stmt = store
            .connection()
            .prepare(if id.is_some() {
                "SELECT id, revision, record FROM media_tasks WHERE id = ?1"
            } else {
                "SELECT id, revision, record FROM media_tasks ORDER BY id"
            })
            .map_err(error)?;
        let mut rows = match id {
            Some(id) => stmt.query([id]),
            None => stmt.query([]),
        }
        .map_err(error)?;
        let mut tasks = Vec::new();
        while let Some(row) = rows.next().map_err(error)? {
            let task_id: String = row.get(0).map_err(error)?;
            let revision = row.get(1).map_err(error);
            let task = row.get::<_, String>(2).map_err(error).and_then(|record| {
                serde_json::from_str::<Task>(&record).map_err(|_| Code::TaskUnavailable)
            });
            match task.and_then(|mut task| {
                task.revision = revision?;
                Ok(task)
            }) {
                Ok(task) => tasks.push(task),
                Err(code) if id.is_none() => {
                    // A scan cannot recover an unreadable record, but other
                    // tasks can still run. Direct lookups report the error.
                    tracing::warn!(
                        task_id,
                        code = code.as_str(),
                        "media task record unreadable"
                    );
                }
                Err(code) => return Err(code),
            }
        }
        Ok(tasks)
    }
}
