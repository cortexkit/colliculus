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
}

#[async_trait]
impl JobRunner for SnapshotRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.runner.run(job).await
    }

    async fn settle(&self, dispatched: &[String]) -> Vec<String> {
        self.snapshots.lock().unwrap().push(dispatched.to_vec());
        // Suspend after Jobs snapshots its tasks but before reading progress, so
        // another settle can join the task and forget its ended progress first.
        tokio::task::yield_now().await;
        self.runner.settle(dispatched).await
    }
}

#[tokio::test(start_paused = true)]
async fn concurrent_settles_never_wait_on_forgotten_progress() {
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
    engine.script_engine(
        "image",
        Script::new(vec![ScriptStep::Output(json!({"images": [{
            "mime": "image/png", "data": "AA==", "bytes": 1,
            "sha256": "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
            "width": 1, "height": 1
        }]}))]),
    );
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
    });
    let jobs = ManagedJobs {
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
    };
    jobs.startup().await.unwrap();
    let id = jobs
        .submit(
            "alice",
            SubmitRequest::new(
                "concurrent-settles".into(),
                Kind::Image,
                JobInput::Image(ImageInput::new("shape".into(), "small".into())),
                "image".into(),
            ),
        )
        .await
        .unwrap()
        .job_id;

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
    assert_eq!(
        jobs.status("alice", StatusRequest::new(id.clone()))
            .await
            .unwrap()
            .status,
        JobStatus::Done
    );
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
