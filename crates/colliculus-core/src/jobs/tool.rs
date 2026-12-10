use super::{sqlite::refusal, EngineBinding};
use crate::routing::ScopedRouting;
use cortexkit_role_media::{errors::Refusal, jobs::ImageInput};
use cortexkit_role_routing::observe::{AccountObserveRequest, ObserveKind};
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
    pub input: ImageInput,
}

impl ToolSubmission {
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
            input,
        }
    }
}

pub struct ToolCall {
    id: String,
    closed: Mutex<bool>,
    routing: Arc<dyn ScopedRouting>,
}

impl ToolCall {
    pub fn new(id: String, routing: Arc<dyn ScopedRouting>) -> Self {
        Self {
            id,
            closed: Mutex::new(false),
            routing,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn routing(&self) -> &dyn ScopedRouting {
        self.routing.as_ref()
    }

    pub(super) fn lock(&self) -> Result<MutexGuard<'_, bool>, Refusal> {
        self.closed
            .lock()
            .map_err(|_| refusal("internal_error", false))
    }

    /// Run a synchronous commit point while the call is open. If needed, take
    /// the lane gate before calling this and the store lock inside `commit`.
    pub fn while_open<T>(&self, commit: impl FnOnce() -> Result<T, Refusal>) -> Result<T, Refusal> {
        let closed = self.lock()?;
        if *closed {
            return Err(refusal("call_closed", false));
        }
        commit()
    }

    /// Close once and take the outcome snapshot before allowing another commit.
    pub fn close_with<T>(&self, snapshot: impl FnOnce() -> T) -> Result<Option<T>, Refusal> {
        let mut closed = self.lock()?;
        if *closed {
            return Ok(None);
        }
        *closed = true;
        Ok(Some(snapshot()))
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
    pub fn job_id(&self) -> &str {
        &self.id
    }

    pub fn call(&self) -> &ToolCall {
        &self.call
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
