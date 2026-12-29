use super::*;
use crate::{
    routing::ScopedRouting,
    usage::{Usage, UsageService},
};
use cortexkit_role_media::usage::UsageReadRequest;
use std::{future::poll_fn, task::Poll, time::Duration};
use tokio::sync::{mpsc, oneshot};

mod media_task;

type Grant = oneshot::Sender<Result<AccountForAnswer, Refusal>>;
type Release = (AccountObserveRequest, oneshot::Sender<()>);

struct ScopedPeer {
    admits: mpsc::UnboundedSender<(AccountForRequest, Grant)>,
    releases: mpsc::UnboundedSender<Release>,
}

impl RoutingService for ScopedPeer {}

impl ScopedRouting for ScopedPeer {
    fn enqueue_account_for(
        &self,
        request: AccountForRequest,
    ) -> Result<oneshot::Receiver<Result<AccountForAnswer, Refusal>>, Refusal> {
        let (send, receive) = oneshot::channel();
        self.admits.send((request, send)).unwrap();
        Ok(receive)
    }

    fn enqueue_release(
        &self,
        request: AccountObserveRequest,
    ) -> Result<oneshot::Receiver<()>, Refusal> {
        let (send, receive) = oneshot::channel();
        self.releases.send((request, send)).unwrap();
        Ok(receive)
    }
}

struct Call {
    call: Arc<ToolCall>,
    admits: mpsc::UnboundedReceiver<(AccountForRequest, Grant)>,
    releases: mpsc::UnboundedReceiver<Release>,
}

impl Call {
    fn new(id: &str) -> Self {
        Self::with_budget_request_id(id, None)
    }

    fn with_budget_request_id(id: &str, request_id: Option<&str>) -> Self {
        let (admit, admits) = mpsc::unbounded_channel();
        let (release, releases) = mpsc::unbounded_channel();
        let routing = Arc::new(ScopedPeer {
            admits: admit,
            releases: release,
        });
        let call = ToolCall::new(id.into(), routing);
        Self {
            call: Arc::new(match request_id {
                Some(id) => call.with_budget_request_id(id.into()),
                None => call,
            }),
            admits,
            releases,
        }
    }

    async fn submit(
        &mut self,
        jobs: &Jobs,
        submission: ToolSubmission,
    ) -> (String, AccountForAnswer) {
        let mut submit = std::pin::pin!(jobs.submit_tool(&self.call, submission));
        pending(submit.as_mut()).await;
        let (request, answer) = self.admits.try_recv().unwrap();
        let grant = grant_at(request, jobs.0.clock.now_ms());
        answer.send(Ok(grant.clone())).unwrap();
        (submit.await.unwrap().job_id, grant)
    }
}

fn grant(request: AccountForRequest) -> AccountForAnswer {
    grant_at(request, 0)
}

fn grant_at(request: AccountForRequest, now: u64) -> AccountForAnswer {
    let until = now + 1000;
    AccountForAnswer::new(
        Admission {
            id: request.admission_id,
            state: "admitted".into(),
        },
        Account {
            provider: request.provider,
            account_id: "scoped-fixture-account".into(),
            credential_id: "scoped-fixture-credential".into(),
            method: "api_key".into(),
        },
        AccountPin::new(
            "scoped-fixture-pin",
            1,
            until,
            until,
            until,
            AccountMode::Admit,
        ),
        AccountReason {
            code: AccountReasonCode::Other("fixture".into()),
            decision_id: request.decision_id.unwrap(),
            policy_version: "1".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "fresh".into(),
        },
    )
}

pub(super) async fn pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

fn binding(f: &Fixture) -> EngineBinding {
    let mut engine = f
        .engines
        .iter()
        .find(|engine| engine.kind == Kind::Image)
        .unwrap()
        .clone();
    engine.local = false;
    engine.into()
}

fn submission(f: &Fixture) -> ToolSubmission {
    ToolSubmission::new(
        "stamped-alfonso".into(),
        Some("fixture-decision".into()),
        binding(f),
        ImageInput::new("a fox".into()).with_size("small".into()),
    )
}

fn lane(f: &Fixture, router: Arc<dyn RoutingService>, runner: Option<Arc<dyn JobRunner>>) -> Jobs {
    let mut engines = f.engines.clone();
    *engines
        .iter_mut()
        .find(|engine| engine.kind == Kind::Image)
        .unwrap() = binding(f).engine;
    Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        engines,
        f.options.clone(),
        f.objects.clone(),
        router,
        runner,
    )
}

fn snapshot(jobs: &Jobs, call: &ToolCall) -> Vec<(String, StatusAnswer)> {
    jobs.close_tool_call(call)
        .unwrap()
        .unwrap()
        .into_iter()
        .map(|job| (job.job_id, job.status))
        .collect()
}

fn job_status(jobs: &Jobs, id: &str) -> StatusAnswer {
    jobs.status_of(TOOL_PRINCIPAL, id).unwrap()
}

fn slot(jobs: &Jobs, id: &str) -> Option<String> {
    let live = jobs.live().unwrap();
    live.into_iter().find(|row| row.job_id == id).unwrap().slot
}

#[tokio::test]
async fn closing_while_submit_waits_for_the_gate_enqueues_no_admission() {
    let f = Fixture::new(LaneOptions::default(), false);
    let jobs = lane(&f, f.router.clone(), None);
    let mut call = Call::new("closing-call");
    let gate = jobs.0.gate.lock().await;
    let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, submission(&f)));
    pending(submit.as_mut()).await;
    assert!(snapshot(&jobs, &call.call).is_empty());
    drop(gate);
    assert_eq!(submit.await.unwrap_err().code, "call_closed");
    assert!(call.admits.try_recv().is_err());
    assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_job_of_a_media_task_is_not_counted_a_second_time() {
    let f = Fixture::new(LaneOptions::default(), false);
    let jobs = lane(&f, f.router.clone(), None);
    Call::new("counted-call")
        .submit(&jobs, submission(&f))
        .await;
    assert_eq!(jobs.live().unwrap().len(), 1);
    assert_eq!(jobs.health(), LaneHealth::default());
    let own = request("own", Kind::Video, 0);
    jobs.submit("alice", own).await.unwrap();
    assert_eq!(jobs.live().unwrap().len(), 2);
    let expected = LaneHealth {
        queued: 1,
        running: 0,
    };
    assert_eq!(jobs.health(), expected);
}

#[tokio::test]
async fn refused_insert_hands_off_release_without_waiting_under_the_gate() {
    for close in [true, false] {
        let f = Fixture::new(LaneOptions::default(), false);
        let owner = Arc::new(super::concurrency::Tracking::default());
        let jobs =
            lane(&f, f.router.clone(), None).with_budget(Budget::new(owner.clone()), owner.clone());
        let mut call = Call::new("refused-insert-call");
        if !close {
            f.store
                .lock()
                .unwrap()
                .connection()
                .execute_batch(
                    "CREATE TRIGGER reject_tool_marker BEFORE INSERT ON tool_jobs
                 BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
                )
                .unwrap();
        }
        let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, submission(&f)));
        pending(submit.as_mut()).await;
        let (request, answer) = call.admits.try_recv().unwrap();
        let grant = grant(request);
        answer.send(Ok(grant.clone())).unwrap();
        if close {
            assert!(snapshot(&jobs, &call.call).is_empty());
        }
        let refused = tokio::time::timeout(Duration::from_secs(2), submit)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(
            refused.code,
            if close {
                "call_closed"
            } else {
                "job_store_unavailable"
            }
        );
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
        let (release, completion) = call.releases.try_recv().unwrap();
        assert_eq!(release.kind, ObserveKind::RunFinished);
        assert_eq!(release.event_id, format!("{}/finished", grant.admission.id));
        assert_eq!(
            release.admission_id.as_deref(),
            Some(grant.admission.id.as_str())
        );
        assert!(jobs.live().unwrap().is_empty());
        if !close {
            f.store
                .lock()
                .unwrap()
                .connection()
                .execute_batch("DROP TRIGGER reject_tool_marker")
                .unwrap();
        }
        let mut other = Call::new("other-call");
        let (job, _) =
            tokio::time::timeout(Duration::from_secs(2), other.submit(&jobs, submission(&f)))
                .await
                .unwrap();
        assert!(jobs.tool_call(&job).is_some());
        assert!(call.releases.try_recv().is_err());
        assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
        drop(completion);
    }
}

#[tokio::test]
async fn reused_client_id_refuses_identical_and_different_jobs_before_admission() {
    let f = Fixture::new(LaneOptions::default(), false);
    let jobs = lane(&f, f.router.clone(), None);
    let mut call = Call::new("dedupe-call");
    let original = submission(&f);
    let client_job_id = original.client_job_id;
    let (id, _) = call.submit(&jobs, original).await;
    let job = jobs.load(&id).unwrap().unwrap();
    assert_eq!(client_job_id.get_version_num(), 4);
    assert_eq!(job.principal, TOOL_PRINCIPAL);
    assert_eq!(job.request.client_job_id, client_job_id.to_string());
    assert_eq!(job.request.agent_id.as_deref(), Some("stamped-alfonso"));
    assert_eq!(job.request.deadline_ms, None);
    assert_eq!(job.deadline_at_ms, None);
    let mut another = Call::new("another-call");
    for prompt in ["a fox", "a wolf"] {
        let mut reused = submission(&f);
        reused.client_job_id = client_job_id;
        reused.input = JobInput::Image(ImageInput::new(prompt.into()).with_size("small".into()));
        let refusal = jobs.submit_tool(&another.call, reused).await.unwrap_err();
        assert_eq!(refusal.code, "client_job_id_reuse");
    }
    assert!(another.admits.try_recv().is_err());
    assert_eq!(jobs.live().unwrap().len(), 1);
}

#[tokio::test]
async fn a_changed_binding_refuses_before_admission() {
    let f = Fixture::new(LaneOptions::default(), false);
    let jobs = lane(&f, f.router.clone(), None);
    let mut call = Call::new("changed-binding-call");
    for changed_locality in [true, false] {
        let mut selected = submission(&f);
        if changed_locality {
            selected.binding.engine.local = true;
        } else {
            selected.binding.account_provider = "other-provider".into();
        }
        let refusal = jobs.submit_tool(&call.call, selected).await.unwrap_err();
        assert_eq!(refusal.code, "internal_error");
    }
    assert!(call.admits.try_recv().is_err());
    assert!(jobs.live().unwrap().is_empty());
}

#[tokio::test]
async fn close_sees_the_insert_before_submit_returns_and_blocks_slot_debit() {
    let f = Fixture::new(LaneOptions::default(), false);
    let jobs = lane(&f, f.router.clone(), Some(f.runner.clone()));
    let mut call = Call::new("slotted-call");
    let lane = jobs.0.lanes[index(&Kind::Image).unwrap()].lock().await;
    let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, submission(&f)));
    pending(submit.as_mut()).await;
    let (request, answer) = call.admits.try_recv().unwrap();
    answer.send(Ok(grant(request))).unwrap();
    // Let the insert commit, but keep dispatch paused at the image lane lock.
    pending(submit.as_mut()).await;
    let rows = snapshot(&jobs, &call.call);
    assert_eq!(rows.len(), 1);
    let (id, status) = &rows[0];
    assert_eq!(status.status, JobStatus::Queued);
    assert!(Arc::ptr_eq(&jobs.tool_call(id).unwrap(), &call.call));
    drop(lane);
    assert_eq!(submit.await.unwrap().job_id, *id);
    assert!(slot(&jobs, id).is_none());
    assert!(f.snapshot()[1].is_empty());
    assert!(jobs.0.tasks.lock().unwrap().is_empty());
    jobs.cancel_queued_tool_jobs(&call.call).await.unwrap();
    assert_eq!(job_status(&jobs, id).status, JobStatus::Cancelled);
    call.releases.try_recv().unwrap().1.send(()).unwrap();
}

type AttemptResult = Result<JobOutput, Failure>;
type Dispatch = (RunJob, Option<ToolJobTask>, oneshot::Sender<AttemptResult>);

async fn next_dispatch(dispatched: &mut mpsc::UnboundedReceiver<Dispatch>) -> Dispatch {
    tokio::time::timeout(Duration::from_secs(2), dispatched.recv())
        .await
        .expect("runner was not dispatched")
        .unwrap()
}

struct Runner(mpsc::UnboundedSender<Dispatch>);

impl Runner {
    async fn pause(&self, job: RunJob, task: Option<ToolJobTask>) -> AttemptResult {
        let (resume, wait) = oneshot::channel();
        self.0
            .send((job, task, resume))
            .unwrap_or_else(|_| panic!("lost test observer"));
        wait.await.unwrap_or_else(|_| Err(failure("call_closed")))
    }
}

#[async_trait]
impl JobRunner for Runner {
    async fn run(&self, job: RunJob) -> AttemptResult {
        self.pause(job, None).await
    }

    async fn run_tool(&self, job: RunJob, task: &ToolJobTask) -> AttemptResult {
        self.pause(job, Some(task.clone())).await
    }

    async fn settle(&self, _: &[Arc<Attempt>]) -> Vec<String> {
        vec![]
    }
}

fn usage(f: &Fixture) -> Arc<Usage> {
    f.store
        .lock()
        .unwrap()
        .migrate(crate::usage::migrations())
        .unwrap();
    Arc::new(Usage::new(f.store.clone(), "reader".into()).with_clock(f.clock.clone()))
}

#[tokio::test]
async fn cleanup_or_refused_start_finishes_queued_job_and_releases_once() {
    for finish_first in [true, false] {
        let f = Fixture::new(LaneOptions::default(), false);
        let usage = usage(&f);
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let jobs = lane(&f, f.router.clone(), Some(Arc::new(Runner(dispatch))));
        let mut call = Call::new("queued-cancel-call");
        let (id, grant) = call.submit(&jobs, submission(&f)).await;
        let (job, task, resume) = next_dispatch(&mut dispatched).await;
        let task = task.unwrap();
        assert_eq!(job.job_id, id);
        assert_eq!(slot(&jobs, &id).as_deref(), Some("single"));
        assert_eq!(snapshot(&jobs, &call.call)[0].1.status, JobStatus::Queued);
        let refusal = usage
            .attempt_started_tool(&task, 1, 25, Some(&grant))
            .unwrap_err();
        assert_eq!(refusal.code, "call_closed");
        assert!(template(&f, &id).is_none());

        if finish_first {
            resume.send(Err(failure(&refusal.code))).unwrap();
            jobs.settle().await.unwrap();
            jobs.cancel_queued_tool_jobs(&call.call).await.unwrap();
        } else {
            jobs.cancel_queued_tool_jobs(&call.call).await.unwrap();
            assert!(resume.is_closed());
            jobs.finish(&id, Err(failure(&refusal.code))).await.unwrap();
        }
        assert!(jobs.0.tasks.lock().unwrap().is_empty());
        let status = job_status(&jobs, &id);
        assert_eq!(status.status, JobStatus::Cancelled);
        assert!(status.failure.is_none());
        let (release, completion) = call.releases.try_recv().unwrap();
        assert_eq!(
            release.admission_id.as_deref(),
            Some(grant.admission.id.as_str())
        );
        assert!(call.releases.try_recv().is_err());
        assert!(jobs.tool_call(&id).is_some());
        drop(task);
        assert!(jobs.tool_call(&id).is_some(), "release still pending");
        completion.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while jobs.tool_call(&id).is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_lapsed_admission_says_unsent_only_while_no_attempt_has_started() {
    for started in [false, true] {
        let f = Fixture::new(LaneOptions::default(), false);
        let usage = usage(&f);
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let jobs = lane(&f, f.router.clone(), Some(Arc::new(Runner(dispatch))));
        let mut call = Call::new("lapsing-call");
        let (id, grant) = call.submit(&jobs, submission(&f)).await;
        let (_job, task, _resume) = next_dispatch(&mut dispatched).await;
        if started {
            usage
                .attempt_started_tool(task.as_ref().unwrap(), 1, 25, Some(&grant))
                .unwrap();
        }
        jobs.fail_admission(&id, failure("admission_lapsed"))
            .await
            .unwrap();
        let ended = job_status(&jobs, &id);
        assert_eq!(ended.status, JobStatus::Failed);
        let lapsed = ended.failure.unwrap();
        assert_eq!(lapsed.code, "admission_lapsed");
        assert_eq!(crate::jobs::is_unsent(&lapsed), !started);

        // A damaged failure doesn't hide that the job is over.
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute("UPDATE jobs SET failure='{' WHERE id=?1", [&id])
            .unwrap();
        let damaged = job_status(&jobs, &id);
        assert_eq!(damaged.status, JobStatus::Failed);
        assert!(!crate::jobs::is_unsent(&damaged.failure.unwrap()));
    }
}

fn template(f: &Fixture, job: &str) -> Option<Value> {
    f.store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT template FROM usage_attempts WHERE job_id=?1",
            [job],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()
        .unwrap()
        .map(|bytes| serde_json::from_slice(&bytes).unwrap())
}

struct GrantRouter;

#[async_trait]
impl RoutingService for GrantRouter {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        Ok(grant(request))
    }
}

#[tokio::test]
async fn scoped_and_ordinary_remote_starts_write_the_same_usage_attribution() {
    let mut templates = Vec::new();
    for tool in [true, false] {
        let f = Fixture::new(LaneOptions::default(), false);
        let usage = usage(&f);
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let jobs = lane(&f, Arc::new(GrantRouter), Some(Arc::new(Runner(dispatch))));
        let mut call = Call::new("attribution-call");
        let (id, grant) = if tool {
            let (id, grant) = call.submit(&jobs, submission(&f)).await;
            (id, Some(grant))
        } else {
            let id = jobs
                .submit(
                    TOOL_PRINCIPAL,
                    request("ordinary-image", Kind::Image, 10)
                        .with_agent_id("stamped-alfonso".into())
                        .with_decision_id("fixture-decision".into()),
                )
                .await
                .unwrap()
                .job_id;
            (id, None)
        };
        let (_, task, _resume) = next_dispatch(&mut dispatched).await;
        if let Some(task) = task {
            assert!(usage
                .attempt_started(TOOL_PRINCIPAL, &id, 1, 25)
                .await
                .is_err());
            usage
                .attempt_started_tool(&task, 1, 25, grant.as_ref())
                .unwrap();
            assert_eq!(snapshot(&jobs, &call.call)[0].1.status, JobStatus::Running);
            jobs.cancel_queued_tool_jobs(&call.call).await.unwrap();
            assert_eq!(job_status(&jobs, &id).status, JobStatus::Running);
            assert!(call.releases.try_recv().is_err());
        } else {
            usage
                .attempt_started(TOOL_PRINCIPAL, &id, 1, 25)
                .await
                .unwrap();
        }
        let mut template = template(&f, &id).unwrap();
        let fields = template.as_object_mut().unwrap();
        fields.remove("record_id");
        fields.remove("job_id");
        assert_eq!(template["credential_ref"], "scoped-fixture-credential");
        assert_eq!(template["auth_method"], "api_key");
        assert_eq!(template["decision_id"], "fixture-decision");
        assert_eq!(template["caller"]["agent_id"], "stamped-alfonso");
        templates.push(template);
        let durable = f
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT admission IS NOT NULL FROM jobs WHERE id=?1",
                [&id],
                |row| row.get::<_, bool>(0),
            )
            .unwrap();
        assert_eq!(durable, !tool);
        jobs.shutdown().await.unwrap();
    }
    assert_eq!(templates[0], templates[1]);
}

#[tokio::test]
async fn restart_fails_only_tagged_queued_jobs_and_accounts_for_running_tool_once() {
    let f = Fixture::new(LaneOptions::default(), false);
    let usage = usage(&f);
    let (dispatch, mut dispatched) = mpsc::unbounded_channel();
    let jobs = lane(&f, f.router.clone(), Some(Arc::new(Runner(dispatch))));
    let mut call = Call::new("restart-call");
    let (running, running_grant) = call.submit(&jobs, submission(&f)).await;
    let (job, task, _resume) = next_dispatch(&mut dispatched).await;
    assert_eq!(job.job_id, running);
    usage
        .attempt_started_tool(&task.unwrap(), 1, 1, Some(&running_grant))
        .unwrap();
    f.now(121_000);
    jobs.dispatch().await.unwrap();
    assert_eq!(job_status(&jobs, &running).status, JobStatus::Running);
    let (queued, _) = call.submit(&jobs, submission(&f)).await;
    assert_eq!(job_status(&jobs, &queued).status, JobStatus::Queued);

    let mut ordinary = BTreeSet::new();
    for (client_id, kind, principal, agent) in [
        ("ordinary-no-agent", Kind::Synthesize, "alice", None),
        (
            "ordinary-with-agent",
            Kind::Video,
            "alice",
            Some("other-alfonso"),
        ),
        (
            "before-switch-on",
            Kind::Transcribe,
            TOOL_PRINCIPAL,
            Some("legacy-alfonso"),
        ),
    ] {
        jobs.set_model_available(kind.as_str(), false)
            .await
            .unwrap();
        let mut request = request(client_id, kind, 10);
        request.agent_id = agent.map(str::to_owned);
        ordinary.insert(jobs.submit(principal, request).await.unwrap().job_id);
    }
    assert!(dispatched.try_recv().is_err());

    // Drop the submit after its routing peer grants admission but before the job is inserted.
    {
        let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, submission(&f)));
        pending(submit.as_mut()).await;
        let (request, answer) = call.admits.try_recv().unwrap();
        answer.send(Ok(grant(request))).unwrap();
    }
    jobs.shutdown().await.unwrap();
    for recovery in 0..2 {
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let replacement = lane(&f, f.router.clone(), Some(Arc::new(Runner(dispatch))));
        replacement.startup().await.unwrap();
        usage.startup().await.unwrap();
        assert_eq!(
            replacement.tool_job_statuses(call.call.id()).unwrap().len(),
            2
        );
        for id in [&running, &queued] {
            let status = replacement
                .status(TOOL_PRINCIPAL, StatusRequest::new(id.clone()))
                .await
                .unwrap();
            assert_eq!(status.status, JobStatus::Failed);
            assert_eq!(status.failure.unwrap().code, "module_restarted");
        }
        let entries = usage
            .read("reader", UsageReadRequest::new(100))
            .await
            .unwrap()
            .entries;
        assert_eq!(entries.len(), 1);
        let record = serde_json::to_value(&entries[0]).unwrap();
        assert_eq!(record["record"]["job_id"], running);
        assert_eq!(record["record"]["caller"]["agent_id"], "stamped-alfonso");
        assert_eq!(record["record"]["failure"]["code"], "module_restarted");
        if recovery == 0 {
            assert_eq!(replacement.dispatch().await.unwrap(), ordinary.len());
            let mut observed = BTreeSet::new();
            for _ in &ordinary {
                let (job, task, _resume) = next_dispatch(&mut dispatched).await;
                assert!(task.is_none());
                observed.insert(job.job_id);
            }
            assert_eq!(observed, ordinary);
            assert!(dispatched.try_recv().is_err());
        }
        replacement.shutdown().await.unwrap();
    }
    assert!(call.releases.try_recv().is_err());
    assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn provider_cap_holds_tool_jobs_under_their_declared_account_provider() {
    // A tool job's row keeps no admission, so only its registration knows the
    // declared provider; the cap must read that one, as the send does.
    for (cap, held) in [("openai-platform", true), ("openai", false)] {
        let f = Fixture::new(
            LaneOptions {
                provider_rate_per_min: BTreeMap::from([(cap.into(), 1)]),
                ..LaneOptions::default()
            },
            false,
        );
        let mut declared = binding(&f);
        declared.engine.provider = "openai".into();
        declared.account_provider = "openai-platform".into();
        let bindings = f
            .engines
            .iter()
            .map(|engine| {
                if engine.kind == Kind::Image {
                    declared.clone()
                } else {
                    engine.clone().into()
                }
            })
            .collect();
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let jobs = Jobs::with_shared_engines(
            f.store.clone(),
            f.clock.clone(),
            Arc::new(RwLock::new(bindings)),
            f.options.clone(),
            f.objects.clone(),
            Arc::new(GrantRouter),
            Some(Arc::new(Runner(dispatch))),
        );
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "INSERT INTO job_provider_sends VALUES ('openai-platform',0)",
                [],
            )
            .unwrap();
        let mut call = Call::new("capped-call");
        let submission = ToolSubmission::new(
            "stamped-alfonso".into(),
            Some("fixture-decision".into()),
            declared.clone(),
            ImageInput::new("a fox".into()).with_size("small".into()),
        );
        // Submit runs dispatch itself; settling here would join the paused attempt.
        let (id, _) = call.submit(&jobs, submission).await;
        if held {
            assert!(dispatched.try_recv().is_err());
            assert!(slot(&jobs, &id).is_none());
            assert_eq!(jobs.next_timer_ms().await.unwrap(), Some(60_000));
            f.now(60_000);
            jobs.fire_timer(60_000).await.unwrap();
        }
        let (job, task, _resume) = next_dispatch(&mut dispatched).await;
        assert_eq!(job.job_id, id);
        assert_eq!(job.account_provider, "openai-platform");
        assert!(task.is_some());
        // The held send starts once the earlier one no longer counts, and
        // then that one is deleted.
        assert_eq!(
            f.snapshot()[1],
            if held {
                vec!["'openai-platform'60000"]
            } else {
                vec!["'openai-platform'0", "'openai-platform'0"]
            },
            "{cap}"
        );
        drop(task);
        jobs.shutdown().await.unwrap();
    }
}
