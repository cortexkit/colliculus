use super::*;
use crate::{
    peers::fake::{RecordingVault, RoutingPeerFake},
    service::{fake, migrate},
    vault::ScopedVault,
};
use colliculus_core::jobs::RunJob;
use colliculus_engines::engine::fake::ScriptedEngine;
use cortexkit_role_media::describe::{Kind, LatencyClass};
use cortexkit_role_media_conformance::{
    peers::RecordingRoutingPeer,
    subject::{Script, ScriptStep},
};
use serde_json::json;
use std::time::Duration;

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
    // snapshot, so a test can act between that snapshot and the progress cleanup
    // that ends the same settle.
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

    async fn settle(&self, dispatched: &[String]) -> Vec<String> {
        self.snapshots.lock().unwrap().push(dispatched.to_vec());
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            let _ = hold.await;
        }
        // Suspend after Jobs snapshots its tasks but before reading progress, so
        // another settle can join the task and forget its ended progress first.
        tokio::task::yield_now().await;
        self.runner.settle(dispatched).await
    }

    fn joined(&self, job: &str) {
        self.runner.joined(job);
    }
}

struct Fixture {
    jobs: Arc<ManagedJobs>,
    snapshots: Arc<SnapshotRunner>,
}

async fn fixture(steps: Vec<ScriptStep>) -> Fixture {
    let mut store = Store::in_memory().unwrap();
    migrate(&mut store).unwrap();
    let store = Arc::new(Mutex::new(store));
    let peer = RecordingRoutingPeer::new();
    let clock: Arc<dyn Clock> = Arc::new(PeerClock(peer.clone()));
    let config = Config::default();
    let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
    let usage = Arc::new(Usage::new(store.clone(), config.usage_reader.clone()));
    let routing = Arc::new(Routing::new(
        store.clone(),
        clock.clone(),
        Arc::new(RoutingPeerFake::new(peer).client()),
        config.renewal_retry_ms,
    ));
    let fact = Engine::new(
        Kind::Image,
        "fixture".into(),
        "image".into(),
        true,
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
            usage,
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
    Fixture { jobs, snapshots }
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
        ),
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
async fn concurrent_settles_never_wait_on_forgotten_progress() {
    let Fixture { jobs, snapshots } = fixture(image_output()).await;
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
        .expect("second concurrent settle waited for progress forgotten by the first settle")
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
    let Fixture { jobs, snapshots } = fixture(image_output()).await;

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

    // The evaluator's poll queues behind the in-flight settle, which then ends
    // with its progress cleanup.
    let mut evaluator = Box::pin(jobs.settle());
    assert!(futures_util::poll!(evaluator.as_mut()).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drive)
        .await
        .expect("the in-flight settle did not finish after its hold was released")
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), evaluator)
        .await
        .expect(
            "the evaluator's settle snapshotted a task whose ended progress an earlier \
             settle forgot without joining it, and waited for that progress forever",
        )
        .unwrap();
    // The held settle saw no task; the evaluator's settle joined the task, then
    // took one more empty snapshot before returning.
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![vec![], vec![id.clone()], vec![]],
        "the evaluator's settle must be the one that joins the task"
    );
    assert!(
        !jobs.runner.tracks(&id),
        "a joined attempt's progress must be forgotten"
    );
    jobs.shutdown().await.unwrap();
}

/// The supervisor's drive loop settles over and over on one task, while request
/// handlers submit jobs and dispatch them between its settles.
#[tokio::test(start_paused = true)]
async fn drive_loop_settles_join_a_task_a_request_dispatched_mid_settle() {
    let Fixture { jobs, snapshots } = fixture(image_output()).await;

    let release = snapshots.hold_next();
    let mut drive = Box::pin(jobs.settle());
    assert!(futures_util::poll!(drive.as_mut()).is_pending());
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![Vec::<String>::new()]
    );

    // A request handler submits while that settle is between its task snapshot
    // and its progress cleanup, and the attempt ends before the cleanup runs.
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
        .expect(
            "the drive loop's next settle snapshotted a task whose ended progress the \
             previous settle forgot without joining it, and waited for that progress forever",
        )
        .unwrap();
    assert_eq!(
        *snapshots.snapshots.lock().unwrap(),
        vec![vec![], vec![id.clone()], vec![]],
        "the drive loop's next settle must be the one that joins the task"
    );
    assert!(
        !jobs.runner.tracks(&id),
        "a joined attempt's progress must be forgotten"
    );
    jobs.shutdown().await.unwrap();
}

/// Cancellation joins the job's task itself, so no settle ever joins it. Its
/// progress must still be forgotten once accounting marks the attempt ended.
#[tokio::test(start_paused = true)]
async fn cancelled_attempt_progress_is_forgotten_after_settle() {
    let Fixture { jobs, .. } = fixture(vec![ScriptStep::Pause]).await;
    let id = submit(&jobs, "cancelled-request").await;
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .expect("settle did not return with the attempt paused")
        .unwrap();
    assert!(jobs.runner.active(&id));

    jobs.cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), jobs.settle())
        .await
        .expect("settle after cancellation did not return")
        .unwrap();
    assert_eq!(status(&jobs, &id).await, JobStatus::Cancelled);
    assert!(
        !jobs.runner.tracks(&id),
        "a cancelled attempt's progress must be forgotten once its task is joined"
    );
    jobs.shutdown().await.unwrap();
}
