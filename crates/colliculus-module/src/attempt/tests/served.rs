use super::*;
use crate::peers::{bus::BusSession, fake::bus::RecordingBus};

async fn fixture(
    enabled: bool,
    behavior: FailureObservationBehavior,
    bus: Option<Arc<BusSession>>,
) -> Fixture {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("served transcript"))]),
    );
    Fixture::with_options(
        engine,
        "fixture",
        Config {
            renewal_retry_ms: 100,
            ..Config::default()
        },
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.success_observations(enabled, behavior);
            if let Some(bus) = bus {
                peer.declare_fact_stream();
                peer.client().with_bus(bus)
            } else {
                peer.client()
            }
        },
    )
    .await
}

fn assert_facts(facts: &[Value], id: &str) {
    assert_eq!(facts.len(), 3, "one started, one served, one finished");
    assert_eq!(facts[0]["kind"], "admission_started");
    assert_eq!(facts[0]["run_id"], id);
    assert_eq!(
        facts[1],
        json!({
            "event_id":format!("{id}/1/served"), "kind":"attempt",
            "admission_id":format!("{id}/1"), "served_account_id":"fixture-account",
            "credential_id":"fixture-credential", "observed_at_ms":0,
            "attempt_outcome":{"status":"served"}
        })
    );
    assert_eq!(facts[2]["kind"], "run_finished");
}

#[tokio::test]
async fn served_batch_direct_reports_exact_success_before_finish() {
    let f = fixture(true, FailureObservationBehavior::Answer, None).await;
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status.as_str(), "done");
    assert_facts(&f.observations(), &id);
    f.settle().await;
    assert_facts(&f.observations(), &id);
}

#[tokio::test]
async fn served_batch_reports_success_when_no_describe_was_held_at_startup() {
    // Startup does not wait for routing's describe. A finish that runs before
    // the background describe lands must ask routing for it, not read its
    // absence as routing lacking success reports.
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("served transcript"))]),
    );
    let f = Fixture::with_options(
        engine,
        "fixture",
        Config {
            renewal_retry_ms: 100,
            ..Config::default()
        },
        FixtureOptions {
            declared: true,
            skip_startup_describe: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.success_observations(true, FailureObservationBehavior::Answer);
            peer.client()
        },
    )
    .await;
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status.as_str(), "done");
    assert_facts(&f.observations(), &id);
}

#[tokio::test]
async fn served_batch_bus_reports_exact_success_before_finish() {
    let fake = Arc::new(RecordingBus::default());
    let bus = Arc::new(BusSession::default());
    bus.install(fake.clone());
    let f = fixture(true, FailureObservationBehavior::Answer, Some(bus.clone())).await;
    let id = f.submit().await;
    f.settle().await;
    let published = fake.attempts.lock().unwrap().clone();
    let facts: Vec<Value> = published
        .iter()
        .map(|p| {
            assert_eq!(p.event, "route_fact");
            let body: Value = serde_json::from_slice(&p.body).unwrap();
            assert_eq!(body["op"], "route.account_observe");
            assert_eq!(body["params"]["event_id"], p.id);
            body["params"].clone()
        })
        .collect();
    assert_facts(&facts, &id);
    assert!(f.observations().is_empty(), "publish-only transport");
    bus.shutdown().await;
}

#[tokio::test]
async fn served_batch_without_capability_sends_no_success() {
    let f = fixture(false, FailureObservationBehavior::Answer, None).await;
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status.as_str(), "done");
    assert_eq!(
        f.observations()
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "run_finished"]
    );
}

#[tokio::test]
async fn failed_and_cancelled_jobs_never_mark_admission_served() {
    for cancelled in [false, true] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine("fixture-model", Script::new(vec![if cancelled {
            ScriptStep::Pause
        } else {
            ScriptStep::Failure(json!({"code":"vendor_refused", "class":"permanent", "message":"invented refusal"}))
        }]));
        let f = Fixture::with_options(
            engine,
            "fixture",
            Config::default(),
            FixtureOptions {
                declared: true,
                ..FixtureOptions::default()
            },
            |peer| {
                peer.success_observations(true, FailureObservationBehavior::Answer);
                peer.client()
            },
        )
        .await;
        let id = f.submit().await;
        f.settle().await;
        if cancelled {
            f.services
                .jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap();
            f.settle().await;
        }
        assert_eq!(
            f.status(&id).await.status.as_str(),
            if cancelled { "cancelled" } else { "failed" }
        );
        let state: String = f
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT state FROM routing_admissions", [], |row| row.get(0))
            .unwrap();
        assert!(serde_json::from_str::<Value>(&state).unwrap()["served_at_ms"].is_null());
        assert!(!f.observations().iter().any(|v| v["kind"] == "attempt"));
    }
}

#[tokio::test]
async fn rate_limited_job_reports_failure_but_never_success() {
    let f = Fixture::with_options(
        Arc::new(ClassifiedEngine(
            ClassifiedOutcome::RateLimited,
            Some("invented_rate_limit".into()),
            Some(20000),
        )),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            ..FixtureOptions::default()
        },
        |peer| {
            peer.success_observations(true, FailureObservationBehavior::Answer);
            peer.client()
        },
    )
    .await;
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status.as_str(), "failed");
    let facts = f.observations();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "transient_backoff", "run_finished"]
    );
    assert_eq!(facts[1]["provider_code"], "invented_rate_limit");
}

#[tokio::test(start_paused = true)]
async fn served_batch_refused_or_unanswered_success_does_not_hold_finish() {
    for behavior in [
        FailureObservationBehavior::Refuse,
        FailureObservationBehavior::NeverAnswer,
    ] {
        let f = fixture(true, behavior, None).await;
        let id = f.submit().await;
        let start = tokio::time::Instant::now();
        // The core coordinator's existing observation timeout is 100ms.
        tokio::time::timeout(std::time::Duration::from_millis(101), async {
            loop {
                f.settle().await;
                if f.observations()
                    .last()
                    .is_some_and(|v| v["kind"] == "run_finished")
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(start.elapsed() <= std::time::Duration::from_millis(100));
        assert_facts(&f.observations(), &id);
    }
}
