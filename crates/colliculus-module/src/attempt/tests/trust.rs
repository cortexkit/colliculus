//! What a withdrawn or unchecked model catalog does to batch jobs.

use super::*;
use crate::{budget::tests::Fake, catalog::fake::ScriptedTrust};
use cortexkit_role_budget::Verdict;

async fn fixture(engine: Arc<dyn Engine>, fake: &Arc<Fake>, local: bool) -> Fixture {
    Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            local,
            budget: fake.client(),
            ..Default::default()
        },
        |peer| peer.client(),
    )
    .await
}

fn scripted() -> Arc<ScriptedEngine> {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
    );
    engine
}

fn held() -> Arc<Fake> {
    Fake::new([Verdict::allow_with_hold("trust-hold", 500_000)])
}

fn kinds(f: &Fixture) -> Vec<String> {
    f.observations()
        .iter()
        .map(|event| event["kind"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_withdrawal_refuses_a_waiting_job_before_the_key_read_or_before_the_send() {
    for during_key_read in [false, true] {
        let engine = scripted();
        let budget = held();
        let f = fixture(engine.clone(), &budget, false).await;
        let id = f.submit().await;
        if during_key_read {
            let trust = f.trust.clone();
            f.vault.on_read(move || trust.withdraw());
        } else {
            f.trust.withdraw();
        }
        f.settle().await;
        let failure = f.status(&id).await.failure.unwrap();
        assert_eq!(failure.code, "engine_unavailable");
        assert_eq!(failure.class, RefusalClass::Permanent);
        assert_eq!(failure.retry_after_ms, None);
        assert_eq!(failure.detail.unwrap()["reason"], "catalog_withdrawn");
        assert_eq!(f.key_calls().len(), usize::from(during_key_read));
        assert!(engine.engine_inputs("fixture-model").is_empty());
        assert_eq!(
            kinds(&f)
                .iter()
                .filter(|kind| *kind == "run_finished")
                .count(),
            1
        );
        assert_eq!(*budget.releases.lock().unwrap(), ["trust-hold"]);
        // A restart must not write usage for the attempt that sent nothing.
        f.services.usage.startup().await.unwrap();
        assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_job_whose_trust_cannot_be_checked_is_refused_as_an_outage() {
    let engine = scripted();
    let budget = held();
    let f = fixture(engine.clone(), &budget, false).await;
    let id = f.submit().await;
    f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
    f.settle().await;
    let failure = f.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "engine_unavailable");
    assert_eq!(failure.class, RefusalClass::Transient);
    assert_eq!(failure.retry_after_ms, Some(5_000));
    assert_eq!(failure.detail.unwrap()["reason"], "catalog_unchecked");
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
}

#[tokio::test]
async fn submitting_during_a_withdrawal_asks_for_no_spending() {
    let budget = held();
    let f = fixture(scripted(), &budget, false).await;
    f.trust.withdraw();
    let error = f
        .services
        .jobs
        .submit("alice", request())
        .await
        .unwrap_err();
    assert_eq!(error.code, "engine_unavailable");
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert_eq!(error.detail.class, RefusalClass::Permanent);
    assert!(budget.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn catalog_trust_sample_voice_message_refusals_and_failure() {
    for (name, withdrawn, reason) in [
        ("voice-message-withdrawn.json", true, "catalog_withdrawn"),
        ("voice-message-unchecked.json", false, "catalog_unchecked"),
    ] {
        let f = fixture(scripted(), &held(), false).await;
        if withdrawn {
            f.trust.withdraw();
        } else {
            f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
        }
        let handler = crate::service::Handler::new(f.services);
        handler.recover().await.unwrap();
        let body = json!({"method":"media.submit","params":request()});
        let error = crate::budget::tests::error_frame(
            handler
                .request_as("reserved:callosum", &serde_json::to_vec(&body).unwrap())
                .await,
        );
        assert_eq!(error["detail"]["reason"], reason);
        crate::catalog::samples::sample(
            name,
            json!({"request":body,"frame":"error","answer":error}),
        );
    }
    let f = fixture(scripted(), &held(), false).await;
    let id = f.submit().await;
    f.trust.withdraw();
    f.settle().await;
    let handler = crate::service::Handler::new(f.services);
    handler.recover().await.unwrap();
    let body = json!({"method":"media.status","params":{"job_id":id}});
    let subc_client_rs::HandlerOutcome::Response(status) = handler
        .request_as("alice", &serde_json::to_vec(&body).unwrap())
        .await
    else {
        panic!("expected a status answer");
    };
    let status = serde_json::from_slice::<Value>(&status).unwrap()["result"].take();
    let request = json!({"method":"media.status","params":{"job_id":"example-job"}});
    crate::catalog::samples::sample(
        "voice-message-failed.json",
        json!({"request":request,"frame":"response","answer":status}),
    );
}

#[tokio::test]
async fn a_local_engine_runs_during_a_withdrawal() {
    let engine = scripted();
    let f = fixture(engine.clone(), &held(), true).await;
    f.trust.withdraw();
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status, JobStatus::Done);
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
}

/// Accepts the job, and the catalog is withdrawn while the vendor works on it.
struct Accepting(Mutex<Option<Arc<ScriptedTrust>>>);

#[async_trait]
impl Engine for Accepting {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }
    async fn run(&self, _: EngineRequest) -> Result<EngineReport, Refusal> {
        self.0.lock().unwrap().as_ref().unwrap().withdraw();
        tokio::task::yield_now().await;
        Ok(EngineReport::new(
            Ok(serde_json::from_value(transcript("accepted")).unwrap()),
            Some(vec![serde_json::from_value(measurement()).unwrap()]),
            None,
            1_000,
        ))
    }
}

#[tokio::test]
async fn a_job_the_vendor_accepted_finishes_during_a_withdrawal() {
    let engine = Arc::new(Accepting(Mutex::default()));
    let budget = held();
    let f = fixture(engine.clone(), &budget, false).await;
    *engine.0.lock().unwrap() = Some(f.trust.clone());
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status, JobStatus::Done);
    let entries = f.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "done");
    assert_eq!(record["measurements"], json!([measurement()]));
    assert_eq!(
        kinds(&f)
            .iter()
            .filter(|kind| *kind == "run_finished")
            .count(),
        1
    );
}
