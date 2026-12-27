//! "Keep on my devices" for batch jobs: at submission, and again when a queued
//! job would be sent.

use super::*;
use crate::budget::tests::{error_frame, Fake};
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};

const REFUSED: &str = "privacy_local_only";

fn config(media: MediaPrivacy) -> Config {
    let mut config = Config::default();
    config
        .privacy
        .insert(Kind::Transcribe, PrivacyRule::new(media, true));
    config
}

fn without_rule() -> Config {
    let mut config = Config::default();
    config.privacy.remove(&Kind::Transcribe);
    config
}

fn scripted() -> Arc<ScriptedEngine> {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
    );
    engine
}

async fn fixture(
    engine: &Arc<ScriptedEngine>,
    budget: &Arc<Fake>,
    local: bool,
    config: Config,
) -> Fixture {
    Fixture::with_options(
        engine.clone(),
        "fixture",
        config,
        FixtureOptions {
            declared: true,
            local,
            budget: budget.client(),
            ..Default::default()
        },
        |peer| peer.client(),
    )
    .await
}

fn rows(store: &Mutex<Store>, table: &str) -> i64 {
    store
        .lock()
        .unwrap()
        .connection()
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn admissions(peer: &RecordingRoutingPeer) -> usize {
    peer.calls()
        .iter()
        .filter(|(method, _)| method == "route.account_for")
        .count()
}

/// A new module instance on the fixture's store, as after a settings change.
async fn restart(
    f: &Fixture,
    engine: &Arc<ScriptedEngine>,
    budget: &Arc<Fake>,
    config: Config,
) -> Services {
    f.services.jobs.shutdown().await.unwrap();
    let clock: Arc<dyn Clock> = Arc::new(PeerClock(f.peer.clone()));
    let fact = Fact::new(
        Kind::Transcribe,
        "fixture".into(),
        "fixture-model".into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    );
    let (rows, _) = colliculus_engines::rows::synthetic_inventory(std::slice::from_ref(&fact));
    let services = crate::service::assemble_with_budget(
        AssemblyInputs {
            voice_front: None,
            stream_engines: None,
            store: f.store.clone(),
            clock: clock.clone(),
            routing: Arc::new(f.routing_fake.client()),
            vault: Arc::new(ScopedVault::new(f.vault.clone())),
            inventory: f.inventory.clone(),
            context: Arc::new(crate::context::with_inputs(
                Arc::new(RecordingContextInputs::new()),
                clock,
                &config,
            )),
            engines: [(
                (Kind::Transcribe, "fixture".into(), "fixture-model".into()),
                engine.clone() as Arc<dyn Engine>,
            )]
            .into(),
            rows,
            catalog: Arc::new(crate::catalog::CatalogService::new(
                f.store.clone(),
                Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                f.trust.clone(),
            )),
            facts: vec![fact],
            config,
        },
        budget.client(),
    )
    .unwrap();
    services.routing.role_describe().await.unwrap();
    services.jobs.startup().await.unwrap();
    services.usage.startup().await.unwrap();
    services.routing.startup().await.unwrap();
    services
}

#[tokio::test]
async fn a_submit_for_audio_kept_on_the_devices_is_refused_before_anything_happens() {
    let engine = scripted();
    let budget = Arc::new(Fake::default());
    let Fixture {
        services,
        store,
        peer,
        vault,
        directory: _directory,
        ..
    } = fixture(&engine, &budget, false, config(MediaPrivacy::LocalOnly)).await;
    let handler = crate::service::Handler::new(services);
    handler.recover().await.unwrap();
    let submit = async |request: Value| {
        let body = json!({"method":"media.submit","params":request});
        error_frame(
            handler
                .request_as("reserved:callosum", &serde_json::to_vec(&body).unwrap())
                .await,
        )
    };

    // What is wrong with the request itself is still said first.
    let valid = json!(request());
    let mut unknown_model = valid.clone();
    unknown_model["model"] = json!("another-model");
    assert_eq!(submit(unknown_model).await["code"], "unsupported");
    let mut undecided = valid.clone();
    undecided.as_object_mut().unwrap().remove("decision_id");
    assert_eq!(submit(undecided).await["code"], "invalid_params");

    assert_eq!(
        submit(valid).await,
        json!({"code":REFUSED, "message":"Your privacy settings keep this on your devices, so it was not sent to an online service",
            "detail":{"class":"permanent", "causes":[{"code":"stays_on_devices", "group":"settings",
                "started":"no", "values":{"kind":"voice_message"}}]}})
    );
    handler.settle().await.unwrap();
    assert!(budget.asked().is_empty());
    assert_eq!(admissions(&peer), 0);
    assert!(vault
        .calls()
        .iter()
        .all(|call| matches!(call, VaultCall::List | VaultCall::Watch)));
    assert!(engine.engine_inputs("fixture-model").is_empty());
    for table in [
        "jobs",
        "jobs_pending_budget",
        "job_provider_sends",
        "usage_attempts",
        "usage_entries",
    ] {
        assert_eq!(rows(&store, table), 0, "{table}");
    }
    handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_local_engine_and_a_kind_without_a_rule_still_run() {
    for (local, config) in [
        (true, config(MediaPrivacy::LocalOnly)),
        (false, without_rule()),
    ] {
        let engine = scripted();
        let budget = Fake::new([Verdict::allow_with_hold("privacy-hold", 500_000)]);
        let f = fixture(&engine, &budget, local, config).await;
        let id = f.submit().await;
        f.settle().await;
        assert_eq!(f.status(&id).await.status.as_str(), "done", "local={local}");
        assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
        assert_eq!(admissions(&f.peer), usize::from(!local));
    }
}

#[tokio::test]
async fn a_job_queued_before_the_choice_was_tightened_fails_unsent_and_its_replay_returns_it() {
    let engine = scripted();
    let budget = Fake::new([Verdict::allow_with_hold("privacy-hold", 500_000)]);
    let f = fixture(&engine, &budget, false, Config::default()).await;
    f.services
        .jobs
        .set_model_available("fixture-model", false)
        .await
        .unwrap();
    let id = f.submit().await;
    assert_eq!(f.status(&id).await.status.as_str(), "queued");

    let tightened = restart(&f, &engine, &budget, config(MediaPrivacy::LocalOnly)).await;
    let replay = || tightened.jobs.submit("alice", request());
    assert_eq!(replay().await.unwrap().job_id, id);
    // The replay doesn't open the door for a new job.
    let mut another = request();
    another.client_job_id = "another-job".into();
    assert_eq!(
        tightened
            .jobs
            .submit("alice", another)
            .await
            .unwrap_err()
            .code,
        REFUSED
    );

    for _ in 0..2 {
        tightened.routing.settle().await.unwrap();
        tightened.jobs.settle().await.unwrap();
    }
    let answer = tightened
        .jobs
        .status("alice", StatusRequest::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(answer.status.as_str(), "failed");
    assert_eq!(
        serde_json::to_value(answer.failure).unwrap(),
        json!({"code":REFUSED, "class":"permanent",
            "message":"Your privacy settings keep this on your devices, so it was not sent to an online service"})
    );
    assert_eq!(replay().await.unwrap().job_id, id);
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert_eq!(admissions(&f.peer), 1);
    let kinds: Vec<_> = f
        .observations()
        .iter()
        .map(|event| event["kind"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, ["run_finished"]);
    assert_eq!(*budget.releases.lock().unwrap(), ["privacy-hold"]);
    // Another start must not write usage for the job that sent nothing.
    tightened.usage.startup().await.unwrap();
    assert_eq!(rows(&f.store, "usage_attempts"), 0);
    assert_eq!(rows(&f.store, "usage_entries"), 0);
    tightened.jobs.shutdown().await.unwrap();
}
