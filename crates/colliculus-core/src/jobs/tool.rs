use super::{sqlite::refusal, EngineBinding, KeyCheck};
use crate::routing::ScopedRouting;
use cortexkit_role_media::{
    errors::{Failure, Refusal},
    jobs::{ImageInput, JobInput, StatusAnswer},
};
use cortexkit_role_routing::{
    account::AccountForAnswer,
    observe::{AccountObserveRequest, ObserveKind},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};
use uuid::Uuid;

pub const TOOL_PRINCIPAL: &str = "reserved:colliculus";

pub struct ToolSubmission {
    pub client_job_id: Uuid,
    pub agent_id: String,
    pub decision_id: Option<String>,
    pub binding: EngineBinding,
    pub input: JobInput,
    pub(super) requires_task_budget: bool,
}

impl ToolSubmission {
    // Remove when the synchronous image handler switches to task-owned spend.
    pub fn new(
        agent_id: String,
        decision_id: Option<String>,
        binding: EngineBinding,
        input: ImageInput,
    ) -> Self {
        Self {
            client_job_id: Uuid::new_v4(),
            agent_id,
            decision_id,
            binding,
            input: JobInput::Image(input),
            requires_task_budget: false,
        }
    }

    /// Prepare a job using the client id already recorded on the media task.
    pub fn from_input(
        client_job_id: Uuid,
        agent_id: String,
        decision_id: Option<String>,
        binding: EngineBinding,
        input: JobInput,
    ) -> Self {
        Self {
            client_job_id,
            agent_id,
            decision_id,
            binding,
            input,
            requires_task_budget: true,
        }
    }
}

const UNSENT: &str = "unsent";

/// Say in a tool job's failure that nothing of it was sent to a provider. The
/// media task then submits a new job for the same output. If the first one was
/// sent after all, the person pays twice, so only code that knows for sure that
/// nothing was sent may call this. A failure's code is no proof of that.
pub fn mark_unsent(failure: &mut Failure) {
    failure
        .detail
        .get_or_insert_default()
        .insert(UNSENT.into(), "true".into());
}

pub fn is_unsent(failure: &Failure) -> bool {
    failure
        .detail
        .as_ref()
        .is_some_and(|detail| detail.contains_key(UNSENT))
}

const NOT_STARTED: &str = "not_started";

/// Say that a start of this program ended the job before anything of it was sent.
/// Unlike an unsent job, it isn't made again by itself.
pub(super) fn mark_not_started(failure: &mut Failure) {
    failure
        .detail
        .get_or_insert_default()
        .insert("reason".into(), NOT_STARTED.into());
}

pub fn is_not_started(failure: &Failure) -> bool {
    failure
        .detail
        .as_ref()
        .and_then(|detail| detail.get("reason"))
        .is_some_and(|reason| reason == NOT_STARTED)
}

/// See [`ToolCall::with_send_check`].
pub type SendCheck = Arc<dyn Fn() -> Result<(), Failure> + Send + Sync>;

pub struct ToolCall {
    id: String,
    state: Mutex<CallState>,
    routing: Arc<dyn ScopedRouting>,
    budget_project: Option<String>,
    budget_request_id: Option<String>,
    send_check: Option<SendCheck>,
    key_check: Option<Arc<dyn KeyCheck>>,
}

#[derive(Default)]
pub(super) struct CallState {
    pub(super) closed: bool,
    replies: HashMap<String, ToolJobReply>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolJobReply {
    pub remote_reply: bool,
    pub provider_code: Option<String>,
}

#[derive(Debug)]
pub struct ToolJobSnapshot {
    pub job_id: String,
    pub status: StatusAnswer,
    pub reply: ToolJobReply,
}

impl ToolCall {
    pub fn new(id: String, routing: Arc<dyn ScopedRouting>) -> Self {
        Self {
            id,
            state: Mutex::default(),
            routing,
            budget_project: None,
            budget_request_id: None,
            send_check: None,
            key_check: None,
        }
    }

    pub fn with_budget_project(mut self, project_id: String) -> Self {
        self.budget_project = Some(project_id);
        self
    }

    pub(super) fn budget_project(&self) -> Option<String> {
        self.budget_project.clone()
    }

    /// Correlate usage with the media task. Any spending hold belongs to that
    /// task, not to the jobs submitted through this call.
    pub fn with_budget_request_id(mut self, request_id: String) -> Self {
        self.budget_request_id = Some(request_id);
        self
    }

    pub(super) fn budget_request_id(&self) -> Option<&str> {
        self.budget_request_id.as_deref()
    }

    /// A job can wait in the queue long after it was approved. The attempt asks
    /// this at the last moment before it sends anything to a provider, and ends
    /// the job with the failure it gets.
    pub fn with_send_check(mut self, check: SendCheck) -> Self {
        self.send_check = Some(check);
        self
    }

    /// Asks about the money of this call's jobs once their paying key is known.
    pub fn with_key_check(mut self, check: Arc<dyn KeyCheck>) -> Self {
        self.key_check = Some(check);
        self
    }

    pub(super) fn key_check(&self) -> Option<Arc<dyn KeyCheck>> {
        self.key_check.clone()
    }

    pub fn check_send(&self) -> Result<(), Failure> {
        self.send_check.as_ref().map_or(Ok(()), |check| check())
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn routing(&self) -> &dyn ScopedRouting {
        self.routing.as_ref()
    }

    pub(super) fn lock(&self) -> Result<MutexGuard<'_, CallState>, Refusal> {
        self.state
            .lock()
            .map_err(|_| refusal("internal_error", false))
    }

    /// Run a synchronous commit point while the call is open. If needed, take
    /// the lane gate before calling this and the store lock inside `commit`.
    pub fn while_open<T>(&self, commit: impl FnOnce() -> Result<T, Refusal>) -> Result<T, Refusal> {
        let state = self.lock()?;
        if state.closed {
            return Err(refusal("call_closed", false));
        }
        commit()
    }

    /// Close once and take the outcome snapshot before allowing another commit.
    pub(super) fn close_with(
        &self,
        statuses: impl FnOnce() -> Result<Vec<(String, StatusAnswer)>, Refusal>,
    ) -> Result<Option<Vec<ToolJobSnapshot>>, Refusal> {
        let mut state = self.lock()?;
        if state.closed {
            return Ok(None);
        }
        state.closed = true;
        Ok(Some(
            statuses()?
                .into_iter()
                .map(|(job_id, status)| ToolJobSnapshot {
                    reply: state.replies.get(&job_id).cloned().unwrap_or_default(),
                    job_id,
                    status,
                })
                .collect(),
        ))
    }
}

pub(super) fn release_request(admission_id: &str, now: u64) -> AccountObserveRequest {
    AccountObserveRequest::new(format!("{admission_id}/finished"), ObserveKind::RunFinished)
        .with_admission_id(admission_id)
        .with_observed_at_ms(now)
}

#[derive(Default)]
pub(super) struct ToolJobs(Mutex<HashMap<String, Entry>>);

struct Entry {
    call: Arc<ToolCall>,
    account_provider: String,
    admission_id: Option<String>,
    terminal: bool,
    tasks: usize,
}

/// Keeps the job's call association alive for the lifetime of an attempt or
/// a detached report. Clone it into any report task that outlives the attempt.
pub struct ToolJobTask {
    registry: Arc<ToolJobs>,
    id: String,
    call: Arc<ToolCall>,
}

impl ToolJobTask {
    /// The scoped routing actor calls this before releasing a replaced admission.
    /// Terminal cleanup either took the old id already or will take the new one.
    pub fn replace_admission(&self, previous: &str, grant: &AccountForAnswer) -> bool {
        let mut jobs = self.registry.0.lock().unwrap();
        let Some(job) = jobs.get_mut(&self.id) else {
            return false;
        };
        if job.terminal || job.admission_id.as_deref() != Some(previous) {
            return false;
        }
        job.admission_id = Some(grant.admission.id.clone());
        true
    }

    pub fn job_id(&self) -> &str {
        &self.id
    }

    pub fn call(&self) -> &ToolCall {
        &self.call
    }

    /// Record the reply before validating or storing any output. The snapshot
    /// can count a reply even when the image is not usable or stored.
    pub fn mark_remote_reply(&self) {
        self.call
            .state
            .lock()
            .unwrap()
            .replies
            .entry(self.id.clone())
            .or_default()
            .remote_reply = true;
    }

    /// Call only for a classified vendor failure, not for details passed through
    /// without classification.
    pub fn record_classified_provider_code(&self, code: &str) {
        if !(1..=64).contains(&code.len())
            || !code
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
        {
            return;
        }
        self.call
            .state
            .lock()
            .unwrap()
            .replies
            .entry(self.id.clone())
            .or_default()
            .provider_code = Some(code.into());
    }
}

impl Clone for ToolJobTask {
    fn clone(&self) -> Self {
        self.registry
            .0
            .lock()
            .unwrap()
            .get_mut(&self.id)
            .unwrap()
            .tasks += 1;
        Self {
            registry: self.registry.clone(),
            id: self.id.clone(),
            call: self.call.clone(),
        }
    }
}

impl Drop for ToolJobTask {
    fn drop(&mut self) {
        let mut jobs = self.registry.0.lock().unwrap();
        let job = jobs.get_mut(&self.id).unwrap();
        job.tasks -= 1;
        if job.terminal && job.tasks == 0 {
            jobs.remove(&self.id);
        }
    }
}

impl ToolJobs {
    pub(super) fn register(
        &self,
        id: String,
        call: Arc<ToolCall>,
        account_provider: String,
        admission_id: Option<String>,
    ) {
        self.0.lock().unwrap().insert(
            id,
            Entry {
                call,
                account_provider,
                admission_id,
                terminal: false,
                tasks: 0,
            },
        );
    }

    pub(super) fn call(&self, id: &str) -> Option<Arc<ToolCall>> {
        self.0.lock().unwrap().get(id).map(|job| job.call.clone())
    }

    /// The provider the job was admitted under, without starting an attempt.
    pub(super) fn account_provider(&self, id: &str) -> Option<String> {
        self.0
            .lock()
            .unwrap()
            .get(id)
            .map(|job| job.account_provider.clone())
    }

    pub(super) fn attempt(self: &Arc<Self>, id: &str) -> Option<(ToolJobTask, String)> {
        let mut jobs = self.0.lock().unwrap();
        let job = jobs.get_mut(id)?;
        Some((self.task(id, job), job.account_provider.clone()))
    }

    pub(super) fn finish(self: &Arc<Self>, id: &str, now: u64) {
        let release = {
            let mut jobs = self.0.lock().unwrap();
            let Some(job) = jobs.get_mut(id) else { return };
            job.terminal = true;
            let release = job
                .admission_id
                .take()
                .map(|admission| (self.task(id, job), release_request(&admission, now)));
            if job.tasks == 0 {
                jobs.remove(id);
            }
            release
        };
        if let Some((task, request)) = release {
            if let Ok(completion) = task.call().routing().enqueue_release(request) {
                tokio::spawn(async move {
                    let _ = completion.await;
                    drop(task);
                });
            }
        }
    }

    fn task(self: &Arc<Self>, id: &str, job: &mut Entry) -> ToolJobTask {
        job.tasks += 1;
        ToolJobTask {
            registry: self.clone(),
            id: id.into(),
            call: job.call.clone(),
        }
    }
}
