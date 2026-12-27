use super::*;
use crate::{
    peers::fake::RoutingPeerFake,
    vault::{StubVault, VaultInventory},
};
use colliculus_core::store::Store;
use cortexkit_role_media::errors::{Failure, RefusalClass};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;

const PROVIDER: &str = "fixture-provider";

async fn start() -> (Handler, Arc<Mutex<Store>>) {
    let mut store = Store::in_memory().unwrap();
    migrate(&mut store).unwrap();
    let store = Arc::new(Mutex::new(store));
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&[]);
    let catalog = fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
    let handler = Handler::new(
        assemble(AssemblyInputs {
            store: store.clone(),
            clock: Arc::new(SystemClock),
            routing: Arc::new(RoutingPeerFake::new(RecordingRoutingPeer::new()).client()),
            vault: Arc::new(StubVault),
            inventory: VaultInventory::default(),
            context: Arc::new(Recording::default()),
            engines: Default::default(),
            stream_engines: None,
            voice_front: None,
            rows,
            catalog,
            facts: vec![],
            config: Default::default(),
        })
        .unwrap(),
    );
    handler.recover().await.unwrap();
    (handler, store)
}

fn saved_job(
    store: &Mutex<Store>,
    id: &str,
    engine: &str,
    failure: Option<&Failure>,
    attempted: bool,
) {
    let store = store.lock().unwrap();
    let db = store.connection();
    let status = if failure.is_some() { "failed" } else { "done" };
    db.execute(
        "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,failure,objects_linked)
         VALUES (?1,'direct',?1,'{\"kind\":\"transcribe\",\"model\":\"fixture-model\"}',?2,1,?3,?4,1)",
        (id, engine, status, failure.map(|failure| serde_json::to_string(failure).unwrap())),
    )
    .unwrap();
    if attempted {
        db.execute(
            "INSERT INTO usage_attempts(job_id,attempt,record_id,template,sent) VALUES (?1,1,?1,'{}',1)",
            [id],
        )
        .unwrap();
    }
}

async fn status(handler: &Handler, id: &str) -> Value {
    let body =
        serde_json::to_vec(&json!({"method":"media.status", "params":{"job_id":id}})).unwrap();
    let subc_client_rs::HandlerOutcome::Response(reply) = handler.request_as("direct", &body).await
    else {
        panic!("expected a status answer for {id}");
    };
    serde_json::from_slice::<Value>(&reply).unwrap()["result"].take()
}

#[tokio::test]
async fn failure_causes_explain_saved_jobs_without_changing_failure_bytes() {
    let (handler, store) = start().await;
    let engine = json!({"provider":PROVIDER,"model":"fixture-model"}).to_string();
    for (id, code, detail, attempted, cause, started, values) in [
        (
            "refused",
            "vendor_refused",
            json!({"provider_code":"invalid_request"}),
            true,
            "provider_refused",
            "unknown",
            json!({"provider":{"id":PROVIDER}}),
        ),
        (
            "proxy",
            "vendor_unavailable",
            json!({"reason":"proxy_unreachable"}),
            true,
            "proxy_unreachable",
            "no",
            json!({"provider":{"id":PROVIDER}}),
        ),
        (
            "interrupted",
            "module_restarted",
            Value::Null,
            true,
            "restarted",
            "unknown",
            Value::Null,
        ),
        (
            "never-sent",
            "module_restarted",
            json!({"reason":"not_started"}),
            false,
            "restarted",
            "no",
            Value::Null,
        ),
        (
            "limit",
            "spend_limit_reached",
            json!({"reason":"limit_reached","scope":"project","resets_at_ms":"1234"}),
            true,
            "spending_limit_reached",
            "unknown",
            json!({"resets_at":1234}),
        ),
    ] {
        let mut failure = Failure::new(
            code.into(),
            RefusalClass::Transient,
            "unchanged wording".into(),
        );
        failure.detail = serde_json::from_value(detail).unwrap();
        failure.retry_after_ms = Some(42);
        saved_job(&store, id, &engine, Some(&failure), attempted);

        let answer = status(&handler, id).await;
        assert_eq!(answer["status"], "failed");
        assert_eq!(
            serde_json::to_vec(&answer["failure"]).unwrap(),
            serde_json::to_vec(&json!(failure)).unwrap(),
            "{id}"
        );
        let [entry] = answer["causes"].as_array().unwrap().as_slice() else {
            panic!("expected one cause for {id}");
        };
        assert_eq!(entry["code"], cause, "{id}");
        assert_eq!(entry["module"], "colliculus");
        assert_eq!(entry["started"], started, "{id}");
        assert_eq!(entry["values"], values, "{id}");
    }
    handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn failure_causes_read_older_rows_without_inventing_missing_engine_facts() {
    let (handler, store) = start().await;
    let old_failure = r#"{"class":"permanent","code":"vendor_refused","message":"The old provider declined it."}"#;
    saved_job(
        &store,
        "older",
        "{}",
        Some(&serde_json::from_str(old_failure).unwrap()),
        false,
    );
    let answer = status(&handler, "older").await;
    assert_eq!(
        serde_json::to_string(&answer["failure"]).unwrap(),
        old_failure
    );
    assert_eq!(answer["causes"][0]["code"], "provider_refused");
    assert!(answer["causes"][0].get("values").is_none());

    let unknown = Failure::new(
        "future_failure".into(),
        RefusalClass::Permanent,
        "unknown to this build".into(),
    );
    saved_job(&store, "unknown", "{}", Some(&unknown), false);
    let answer = status(&handler, "unknown").await;
    assert_eq!(answer["failure"], json!(unknown));
    assert!(answer.get("causes").is_none());
    handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn failure_causes_are_omitted_from_a_successful_status_and_healthy_report() {
    let (handler, store) = start().await;
    saved_job(&store, "successful", "{}", None, false);
    assert_eq!(
        status(&handler, "successful").await,
        json!({"status":"done"})
    );
    let health = handler.health_answer().await;
    assert_eq!(health.report().status, HealthStatus::Ok);
    assert!(json!(health).get("causes").is_none());
    handler.shutdown().await.unwrap();
}
