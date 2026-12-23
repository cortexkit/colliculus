use super::*;

const DAY_MS: u64 = 86_400_000;
const MINUTE_MS: u64 = 60_000;

impl Fixture {
    fn rows(&self) -> Vec<i64> {
        let store = self.store.lock().unwrap();
        ["jobs", "routing_admissions", "usage_attempts"]
            .into_iter()
            .map(|table| {
                store
                    .connection()
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })
                    .unwrap()
            })
            .collect()
    }
}

#[tokio::test]
async fn a_finished_job_is_readable_for_a_day_and_then_unknown() {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("spoken-text-marker"))]),
    );
    let fixture = Fixture::with_options(
        engine.clone(),
        "openai",
        Config::default(),
        FixtureOptions {
            declared: true,
            bias_limit: Some(cortexkit_role_media::bias::BiasLimit::new(
                cortexkit_role_media::bias::BiasUnit::Phrase,
                10,
            )),
            ..FixtureOptions::default()
        },
        |peer| peer.client(),
    )
    .await;
    let mut request = request();
    let JobInput::Transcribe(input) = &mut request.input else {
        unreachable!()
    };
    input.bias = Some(
        serde_json::from_value(json!({"terms":[{"text":"name-marker","weight":1.0}]})).unwrap(),
    );
    let id = fixture
        .services
        .jobs
        .submit("alice", request.clone())
        .await
        .unwrap()
        .job_id;
    fixture.settle().await;
    fixture.settle().await;
    assert_eq!(fixture.status(&id).await.status, JobStatus::Done);
    assert_eq!(fixture.rows(), [1, 1, 1]);
    let entries = fixture.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    let file = fixture.directory.path().join("media.sqlite");
    let copies = |marker: &str| {
        std::fs::read(&file)
            .unwrap()
            .windows(marker.len())
            .filter(|bytes| *bytes == marker.as_bytes())
            .count()
    };
    let holds = |marker: &str| copies(marker) > 0;
    let audio = STANDARD.encode(wav());
    let contents = ["spoken-text-marker", "name-marker", &audio[..64]];
    for content in contents {
        assert!(holds(content), "{content}");
    }
    // Every status change rewrote the row, whose names lie behind the audio in
    // pages of their own. Each earlier copy must be overwritten at once.
    assert_eq!(copies("name-marker"), 1);

    fixture.advance_jobs(DAY_MS - MINUTE_MS).await;
    assert!(fixture
        .services
        .jobs
        .result("alice", ResultRequest::new(id.clone()))
        .await
        .is_ok());
    fixture.advance_jobs(MINUTE_MS).await;

    let jobs = &fixture.services.jobs;
    for code in [
        jobs.status("alice", StatusRequest::new(id.clone()))
            .await
            .unwrap_err()
            .code,
        jobs.result("alice", ResultRequest::new(id.clone()))
            .await
            .unwrap_err()
            .code,
        jobs.cancel("alice", CancelRequest::new(id.clone()))
            .await
            .unwrap_err()
            .code,
    ] {
        assert_eq!(code, "unknown_job");
    }
    assert_eq!(fixture.rows(), [0, 0, 0]);
    for content in contents {
        assert!(!holds(content), "{content}");
    }
    // The feed keeps its id, its head and its one entry, also after recovery.
    fixture.services.usage.startup().await.unwrap();
    assert_eq!(fixture.entries().await, entries);

    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("again"))]),
    );
    let again = jobs.submit("alice", request).await.unwrap().job_id;
    assert_ne!(again, id, "the client id is free again");
}
