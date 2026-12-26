use super::*;
use crate::{
    peers::{
        fake::{RecordingVault, RoutingPeerFake},
        PeerError, PeerTransport, RoutingClient,
    },
    service::{fake, migrate},
    vault::ScopedVault,
};
use colliculus_core::{
    jobs::{Attempt, RunJob},
    usage::UsageService,
};
use colliculus_engines::engine::fake::ScriptedEngine;
use cortexkit_role_media::{
    describe::{Kind, LatencyClass},
    usage::{UsageReadRequest, UsageStatus},
};
use cortexkit_role_media_conformance::{
    peers::RecordingRoutingPeer,
    subject::{Script, ScriptStep},
};
use serde_json::{json, Value};
use std::{sync::OnceLock, time::Duration};
use tokio::sync::Notify;

struct PeerClock(RecordingRoutingPeer);

impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

struct SnapshotRunner {
    runner: Arc<AttemptRunner>,
    snapshots: Mutex<Vec<Vec<String>>>,
    // When armed, the next barrier call waits here after recording its
    // snapshot, so a test can act between that snapshot and the barrier itself.
    hold: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl SnapshotRunner {
    fn hold_next(&self) -> tokio::sync::oneshot::Sender<()> {
        let (release, hold) = tokio::sync::oneshot::channel();
        *self.hold.lock().unwrap() = Some(hold);
        release
    }
}

#[async_trait]
impl JobRunner for SnapshotRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.runner.run(job).await
    }

    async fn settle(&self, dispatched: &[Arc<Attempt>]) -> Vec<String> {
        let ids = dispatched
            .iter()
            .map(|attempt| attempt.job_id().to_owned())
            .collect();
        self.snapshots.lock().unwrap().push(ids);
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            let _ = hold.await;
        }
        // Suspend after Jobs snapshots its tasks but before reading progress, so
        // another settle can join the task first.
        tokio::task::yield_now().await;
        self.runner.settle(dispatched).await
    }
}

/// Routing that keeps its answer to the first finished run until a test lets it go.
struct HeldFinish {
    inner: RoutingPeerFake,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    held: OnceLock<()>,
}

#[async_trait]
impl PeerTransport for HeldFinish {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        if params["kind"] == "run_finished" && self.held.set(()).is_ok() {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.call(method, params).await
    }
}

struct Fixture {
    jobs: Arc<ManagedJobs>,
    snapshots: Arc<SnapshotRunner>,
    usage: Arc<Usage>,
    peer: RecordingRoutingPeer,
}

async fn fixture(steps: Vec<ScriptStep>) -> Fixture {
    fixture_with(steps, true, |peer| peer.client()).await
}

async fn fixture_with(
    steps: Vec<ScriptStep>,
    local: bool,
    client: impl FnOnce(RoutingPeerFake) -> RoutingClient,
) -> Fixture {
    let mut store = Store::in_memory().unwrap();
    migrate(&mut store).unwrap();
    let store = Arc::new(Mutex::new(store));
    let peer = RecordingRoutingPeer::new();
    let clock: Arc<dyn Clock> = Arc::new(PeerClock(peer.clone()));
    let config = Config::default();
    let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
    let usage = Arc::new(Usage::for_spending_tracker(store.clone()));
    let routing = Arc::new(Routing::new(
        store.clone(),
        clock.clone(),
        Arc::new(client(RoutingPeerFake::new(peer.clone()))),
        config.renewal_retry_ms,
    ));
    let fact = Engine::new(
        Kind::Image,
        "fixture".into(),
        "image".into(),
        local,
        vec!["image/png".into()],
        LatencyClass::Batch,
    )
    .with_sizes(vec!["small".into()]);
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(std::slice::from_ref(&fact));
    let catalog = fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
    let vault = Arc::new(RecordingVault::new());
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine("image", Script::new(steps));
    let runner = Arc::new(AttemptRunner::new(
        RunnerServices {
            clock: clock.clone(),
            objects: objects.clone(),
            routing: routing.clone(),
            usage: usage.clone(),
            vault: Arc::new(ScopedVault::new(vault.clone())),
            inventory: fake::synthetic_inventory(&vault, &rows).await,
        },
        [(
            (Kind::Image, "fixture".into(), "image".into()),
            engine as Arc<dyn EngineAdapter>,
        )]
        .into(),
        rows,
        catalog,
        config,
    ));
    let snapshots = Arc::new(SnapshotRunner {
        runner: runner.clone(),
        snapshots: Mutex::default(),
        hold: Mutex::default(),
    });
    let jobs = Arc::new(ManagedJobs {
        jobs: Jobs::new(
            store,
            clock,
            vec![fact],
            LaneOptions::default(),
            objects,
            routing.clone(),
            Some(snapshots.clone()),
        ),
        runner,
        routing,
        settle_gate: AsyncMutex::new(()),
    });
    let work: Arc<dyn AdmissionWork> = jobs.clone();
    jobs.routing.bind_work(Arc::downgrade(&work)).unwrap();
    jobs.startup().await.unwrap();
    Fixture {
        jobs,
        snapshots,
        usage,
        peer,
    }
}

fn image_output() -> Vec<ScriptStep> {
    vec![ScriptStep::Output(json!({"images": [{
        "mime": "image/png", "data": "AA==", "bytes": 1,
        "sha256": "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
        "width": 1, "height": 1
    }]}))]
}

async fn submit(jobs: &ManagedJobs, client_job_id: &str) -> String {
    jobs.submit(
        "alice",
        SubmitRequest::new(
            client_job_id.into(),
            Kind::Image,
            JobInput::Image(ImageInput::new("shape".into()).with_size("small".into())),
            "image".into(),
        )
        .with_decision_id("fixture-decision".into()),
    )
    .await
    .unwrap()
    .job_id
}

async fn status(jobs: &ManagedJobs, id: &str) -> JobStatus {
    jobs.status("alice", StatusRequest::new(id.into()))
        .await
        .unwrap()
        .status
}

/// Let spawned job tasks run, without settling, until the job is terminal.
async fn wait_terminal(jobs: &ManagedJobs, id: &str) -> JobStatus {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = status(jobs, id).await;
            if status != JobStatus::Queued && status != JobStatus::Running {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the dispatched job never became terminal outside settle")
}

#[tokio::test(start_paused = true)]
async fn only_one_of_two_settles_joins_a_task() {
    let Fixture {
        jobs, snapshots, ..
    } = fixture(image_output()).await;
    let id = submit(&jobs, "concurrent-settles").await;

    let mut first = Box::pin(jobs.settle());
    let mut second = Box::pin(jobs.settle());
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    assert_eq!(*snapshots.snapshots.lock().unwrap(), vec![vec![id.clone()]]);
    // Poll without yielding the test task: without serialization both callers
    // snapshot the same dispatched job before either can finish settling it.
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    tokio::time::timeout(Duration::from_secs(5), first)
        .await
        .expect("first settle did not join the completed attempt")
        .unwrap();
    assert_eq!(status(&jobs, &id).await, JobStatus::Done);
    tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("second concurrent settle did not return after the first joined the task")
        .unwrap();
    assert_eq!(
        snapshots
            .snapshots
            .lock()
            .unwrap()
            .iter()
            .filter(|snapshot| snapshot.contains(&id))
            .count(),
        1,
        "a later settle must not snapshot a task already joined by an earlier settle"
    );
    jobs.shutdown().await.unwrap();
}

/// The operator evaluation submits a job and then polls settle, while the
/// supervisor's drive loop settles on its own task. Submission dispatches the
/// job's task outside both settles.
#[tokio::test(start_paused = true)]
async fn settle_keeps_progress_of_a_task_dispatched_after_its_snapshot() {
    let Fixture {
        jobs, snapshots, ..
    } = fixture(image_output()).await;

    // The drive loop's settle snapshots an empty task set and stays in flight.
    let release = snapshots.hold_next();
    let mut drive = Box::pin(jobs.settle());
    assert!(futures_util::poll!(drive.as_mut()).is_pending());
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![Vec::<String>::new()]
    );

    // The evaluator's submission dispatches the job outside any settle, and the
    // attempt ends while its task is still owned by Jobs.
    let id = submit(&jobs, "evaluation-clip").await;
    assert_eq!(wait_terminal(&jobs, &id).await, JobStatus::Done);

    // The evaluator's poll queues behind the in-flight settle.
    let mut evaluator = Box::pin(jobs.settle());
    assert!(futures_util::poll!(evaluator.as_mut()).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("the in-flight settle did not finish after its hold was released")
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), evaluator)
        .await
        .expect("the evaluator's settle waited for an attempt that had already ended")
        .unwrap();
    // The held settle saw no task; the evaluator's settle joined the task, then
    // took one more empty snapshot before returning.
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![vec![], vec![id.clone()], vec![]],
        "the evaluator's settle must be the one that joins the task"
    );
    assert!(
        jobs.runner.attempt(&id).is_none(),
        "an ended attempt must be forgotten"
    );
    jobs.shutdown().await.unwrap();
}

/// The supervisor's drive loop settles over and over on one task, while request
/// handlers submit jobs and dispatch them between its settles.
#[tokio::test(start_paused = true)]
async fn drive_loop_settles_join_a_task_a_request_dispatched_mid_settle() {
    let Fixture {
        jobs, snapshots, ..
    } = fixture(image_output()).await;

    let release = snapshots.hold_next();
    let mut drive = Box::pin(jobs.settle());
    assert!(futures_util::poll!(drive.as_mut()).is_pending());
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![Vec::<String>::new()]
    );

    // A request handler submits while that settle holds its task snapshot, and
    // the attempt ends before the settle does.
    let id = submit(&jobs, "production-request").await;
    assert_eq!(wait_terminal(&jobs, &id).await, JobStatus::Done);
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("the in-flight settle did not finish after its hold was released")
        .unwrap();

    // The loop's next pass must join the task. A pass that waits here would stop
    // every timer-driven duty the loop runs after settling.
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .expect("the drive loop's next settle waited for an attempt that had already ended")
        .unwrap();
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![vec![], vec![id.clone()], vec![]],
        "the drive loop's next settle must be the one that joins the task"
    );
    assert!(
        jobs.runner.attempt(&id).is_none(),
        "an ended attempt must be forgotten"
    );
    jobs.shutdown().await.unwrap();
}

/// Cancellation joins the job's task itself, so no settle ever joins it. The
/// attempt must still be forgotten once its accounting is finished.
#[tokio::test(start_paused = true)]
async fn a_cancelled_attempt_is_forgotten_after_settle() {
    let Fixture { jobs, .. } = fixture(vec![ScriptStep::Pause]).await;
    let id = submit(&jobs, "cancelled-request").await;
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .expect("settle did not return with the attempt paused")
        .unwrap();
    assert!(jobs.runner.attempt(&id).is_some());

    jobs.cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .expect("settle after cancellation did not return")
        .unwrap();
    assert_eq!(status(&jobs, &id).await, JobStatus::Cancelled);
    assert!(
        jobs.runner.attempt(&id).is_none(),
        "a cancelled attempt must be forgotten once its accounting is finished"
    );
    jobs.shutdown().await.unwrap();
}

/// The supervisor's settle sees a task before the executor has run it once, and
/// a cancel stops it there. Were settle to wait for its progress, every timer
/// that the drive loop runs would stop with it.
#[tokio::test(start_paused = true)]
async fn a_cancel_before_the_first_poll_leaves_no_settle_waiting() {
    let Fixture {
        jobs,
        snapshots,
        usage,
        ..
    } = fixture(image_output()).await;
    let id = submit(&jobs, "cancelled-at-once").await;
    let release = snapshots.hold_next();
    let mut drive = Box::pin(jobs.settle());
    assert!(futures_util::poll!(drive.as_mut()).is_pending());
    assert_eq!(*snapshots.snapshots.lock().unwrap(), vec![vec![id.clone()]]);

    let answer = jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(answer.status, JobStatus::Cancelled);
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("settle waited for an attempt that never began")
        .unwrap();
    assert_eq!(status(&jobs, &id).await, JobStatus::Cancelled);

    // The lane goes on, and only the next job has used anything.
    let next = submit(&jobs, "next").await;
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status(&jobs, &next).await, JobStatus::Done);
    let entries = usage
        .read("reserved:astrocyte", UsageReadRequest::new(100))
        .await
        .unwrap()
        .entries;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].record.as_ref().unwrap().job_id.as_ref(),
        Some(&next)
    );
    jobs.shutdown().await.unwrap();
}

/// Cancel is still telling routing that the run finished when the drive loop's
/// settle comes across the same aborted attempt.
#[tokio::test(start_paused = true)]
async fn a_settle_waits_while_a_cancel_cleans_up_the_attempt() {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let Fixture {
        jobs, usage, peer, ..
    } = fixture_with(vec![ScriptStep::Pause], false, |inner| {
        RoutingClient::new(Arc::new(HeldFinish {
            inner,
            entered: entered.clone(),
            release: release.clone(),
            held: OnceLock::new(),
        }))
    })
    .await;
    let id = submit(&jobs, "cancelled-while-settling").await;
    jobs.settle().await.unwrap();
    assert_eq!(status(&jobs, &id).await, JobStatus::Running);

    let mut cancel = Box::pin(jobs.cancel("alice", CancelRequest::new(id.clone())));
    tokio::select! {
        _ = cancel.as_mut() => panic!("cancel did not wait for its report"),
        () = entered.notified() => {}
    }
    let mut settle = Box::pin(jobs.settle());
    for _ in 0..10 {
        assert!(futures_util::poll!(settle.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
    release.notify_one();
    let (cancelled, settled) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(cancel, settle)
    })
    .await
    .expect("one caller waited for the other for ever");
    assert_eq!(cancelled.unwrap().status, JobStatus::Cancelled);
    settled.unwrap();
    assert!(jobs.runner.attempt(&id).is_none());

    let finished = peer
        .calls()
        .into_iter()
        .filter(|(_, body)| body["kind"] == "run_finished")
        .count();
    assert_eq!(finished, 1);
    let entries = usage
        .read("reserved:astrocyte", UsageReadRequest::new(100))
        .await
        .unwrap()
        .entries;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].record.as_ref().unwrap().status,
        UsageStatus::Cancelled
    );
    jobs.settle().await.unwrap();
    jobs.shutdown().await.unwrap();
}
