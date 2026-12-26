//! An engine whose first reply can't be read takes no more jobs.

use super::*;

fn scripted(outputs: Vec<Value>) -> Arc<ScriptedEngine> {
    let engine = Arc::new(ScriptedEngine::new());
    let steps = outputs.into_iter().map(ScriptStep::Output).collect();
    engine.script_engine("fixture-model", Script::new(steps));
    engine
}

fn another(id: &str) -> SubmitRequest {
    let mut request = request();
    request.client_job_id = id.into();
    request
}

#[tokio::test]
async fn an_engine_without_any_result_is_paid_for_one_unreadable_reply_only() {
    let engine = scripted(vec![json!({"unexpected":true}), transcript("unused")]);
    let f = Fixture::new(engine.clone(), "fixture", false, Config::default()).await;
    let id = f.submit().await;
    f.settle().await;
    let failure = f.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "vendor_malformed_reply");

    let refused = f
        .services
        .jobs
        .submit("alice", another("another-job"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "engine_unavailable");
    assert_eq!(refused.detail.members["reason"], "unreadable_reply");
    // The first request is still answered with its own job.
    assert_eq!(f.submit().await, id);
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
}

#[tokio::test]
async fn an_unreadable_reply_after_a_result_is_an_ordinary_failure() {
    let engine = scripted(vec![
        transcript("first"),
        json!({"unexpected":true}),
        transcript("third"),
    ]);
    let f = Fixture::new(engine, "fixture", false, Config::default()).await;
    for (id, status) in [("first", "done"), ("second", "failed"), ("third", "done")] {
        let job = f.services.jobs.submit("alice", another(id)).await.unwrap();
        f.settle().await;
        assert_eq!(f.status(&job.job_id).await.status.as_str(), status, "{id}");
    }
}
