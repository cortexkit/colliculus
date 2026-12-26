use super::*;
use crate::peers::{PeerError, PeerTransport, RoutingClient};
use std::sync::OnceLock;

const DEADLINE_MS: u64 = 10;

/// Moves the clock to the deadline once, when a chosen step begins.
#[derive(Clone, Default)]
struct Late(Arc<OnceLock<RecordingRoutingPeer>>);

impl Late {
    fn arrive(&self) {
        let peer = self.0.get().unwrap();
        if peer.now_ms() < DEADLINE_MS {
            peer.advance_clock(DEADLINE_MS);
        }
    }
}

struct LateBeforeStart(Late, Arc<ScriptedEngine>);

#[async_trait]
impl Engine for LateBeforeStart {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        self.0.arrive();
        Ok(request.decoded_duration_ms)
    }
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.1.run(request).await
    }
}

struct LateBeforeSend(Late, RoutingPeerFake);

#[async_trait]
impl PeerTransport for LateBeforeSend {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        if params["kind"] == "admission_started" {
            self.0.arrive();
        }
        self.1.call(method, params).await
    }
}

async fn submit(fixture: &Fixture) -> String {
    let mut request = request();
    request.deadline_ms = Some(DEADLINE_MS);
    let jobs = &fixture.services.jobs;
    jobs.submit("alice", request).await.unwrap().job_id
}

#[tokio::test]
async fn an_attempt_neither_starts_nor_sends_after_the_deadline() {
    for before_start in [true, false] {
        let engine = Arc::new(ScriptedEngine::new());
        let late = Late::default();
        let adapter: Arc<dyn Engine> = if before_start {
            Arc::new(LateBeforeStart(late.clone(), engine.clone()))
        } else {
            engine.clone()
        };
        let fixture = Fixture::with_options(
            adapter,
            "fixture",
            Config::default(),
            FixtureOptions {
                declared: true,
                ..FixtureOptions::default()
            },
            |inner| {
                if before_start {
                    inner.client()
                } else {
                    RoutingClient::new(Arc::new(LateBeforeSend(late.clone(), inner)))
                }
            },
        )
        .await;
        assert!(late.0.set(fixture.peer.clone()).is_ok());
        let id = submit(&fixture).await;
        fixture.services.jobs.settle().await.unwrap();

        let failure = fixture.status(&id).await.failure.unwrap();
        assert_eq!(failure.code, "deadline_exceeded");
        assert_eq!(failure.class, RefusalClass::Transient);
        assert!(engine.engine_inputs("fixture-model").is_empty());
        // Nothing was sent, so nothing was used.
        fixture.services.usage.startup().await.unwrap();
        assert_eq!(fixture.entries().await["entries"], json!([]));
        let started: &[&str] = if before_start {
            &["run_finished"]
        } else {
            &["admission_started", "run_finished"]
        };
        let observed = fixture.observations();
        let kinds: Vec<_> = observed
            .iter()
            .map(|event| event["kind"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, started);
    }
}

#[tokio::test]
async fn a_reply_that_comes_after_the_deadline_ends_the_job_as_late_and_is_accounted_for() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![
            ScriptStep::Pause,
            ScriptStep::Output(transcript("answer")),
        ])
        .with_measurements(vec![measurement()]),
    );
    let fixture = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
    let id = submit(&fixture).await;
    fixture.settle().await;
    assert_eq!(fixture.status(&id).await.status, JobStatus::Running);

    // The reply is there before anything has fired the deadline's timer.
    fixture.peer.advance_clock(DEADLINE_MS);
    engine.release_engine("fixture-model");
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fixture.status(&id).await.status == JobStatus::Running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    fixture.settle().await;

    let failure = fixture.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "deadline_exceeded");
    let result = fixture
        .services
        .jobs
        .result("alice", ResultRequest::new(id))
        .await;
    assert_eq!(result.unwrap_err().code, "job_not_done");
    let entries = fixture.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "failed");
    assert_eq!(record["failure"], serde_json::to_value(failure).unwrap());
    assert_eq!(record["measurements"], json!([measurement()]));
}
