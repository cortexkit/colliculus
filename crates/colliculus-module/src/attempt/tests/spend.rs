use super::*;
use crate::{
    budget::tests::{
        assert_unpriced, astro_sample, audio_pricing, contract_sample, error_frame,
        fill_outage_allowance, forget_price, key_limit, limit, limits_none, limits_set, sample,
        unsynced, Answer, Fake,
    },
    peers::fake::VaultListReply,
    vault::InventorySnapshot,
};
use cortexkit_role_budget::Verdict;

async fn fixture(engine: Arc<ScriptedEngine>, fake: &Arc<Fake>, local: bool) -> Fixture {
    fixture_with_budget(engine, fake.client(), local).await
}

async fn fixture_with_budget(
    engine: Arc<ScriptedEngine>,
    budget: colliculus_core::budget::Budget,
    local: bool,
) -> Fixture {
    Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            local,
            budget,
            ..Default::default()
        },
        |peer| peer.client(),
    )
    .await
}

fn refused() -> Verdict {
    Verdict::Refuse { limit: limit() }
}

fn pending() -> Verdict {
    Verdict::Pending {
        limit: limit(),
        card_id: "card-voice-message".into(),
    }
}

/// Lists a second usable key for the same account, so that only routing can tell
/// which one pays. It always chooses `fixture-credential`.
async fn add_second_key(f: &Fixture) {
    let InventorySnapshot::Known(mut keys) = f.inventory.snapshot() else {
        panic!("expected a list of keys");
    };
    let mut second = keys[0].clone();
    second.credential_id = "second-reference".into();
    keys.push(second);
    f.vault.script_list(vec![VaultListReply::Entries(keys)]);
    let vault = ScopedVault::new(f.vault.clone());
    assert!(f.inventory.refresh(&vault).await);
}

/// A priced voice message with two keys, whose routing can name the second one.
pub(super) async fn two_keys(engine: Arc<ScriptedEngine>, fake: &Arc<Fake>) -> Fixture {
    let f = Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            budget: fake.client(),
            ..Default::default()
        },
        |peer| {
            peer.offer_other_key();
            peer.client()
        },
    )
    .await;
    f.peer.set_admission_ttl_ms(60_000);
    price_audio(&f);
    add_second_key(&f).await;
    f.vault.allow_default_for("second-reference");
    f
}

/// Makes the fixture's second of audio cost something.
fn price_audio(f: &Fixture) {
    price_job(f, audio_pricing());
}

fn price_job(f: &Fixture, pricing: colliculus_core::catalog::Pricing) {
    use colliculus_core::catalog::{self, CatalogAnswer, CatalogValue};
    let store = f.store.lock().unwrap();
    let catalog = catalog::record(&store, "fixture", "fixture-model")
        .unwrap()
        .unwrap();
    let CatalogValue::Entry(mut entry) = catalog.value else {
        panic!("expected a priced entry");
    };
    entry.pricing = pricing;
    let answer = CatalogAnswer {
        trust_id: None,
        resolved_at_ms: Some(catalog.resolved_at_ms),
        value: CatalogValue::Entry(entry),
    };
    catalog::apply(&store, "fixture", "fixture-model", &answer).unwrap();
}

pub(super) fn transcribing() -> Arc<ScriptedEngine> {
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
    );
    engine
}

#[tokio::test(start_paused = true)]
async fn spend_outage_leaving_during_submit_wait_takes_no_job_hold_or_admission() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let engine = transcribing();
    let budget = fake.client();
    fill_outage_allowance(&budget).await;
    let f = fixture_with_budget(engine.clone(), budget, false).await;
    price_audio(&f);
    let handler = crate::service::Handler::new(f.services.clone());
    let (disconnect, gone) = tokio::sync::oneshot::channel();
    let mut submit =
        Box::pin(
            handler.submit_from_request("alice", None, false, json!(request()), async {
                gone.await.unwrap();
            }),
        );

    tokio::select! {
        result = &mut submit => panic!("expected a spending wait, got {result:?}"),
        _ = fake.wait_for_calls(2) => {},
    }
    fake.reply(Verdict::allow_with_hold("must-not-be-taken", 500_000));
    disconnect.send(()).unwrap();
    let now = tokio::time::Instant::now();
    assert_eq!(submit.await.unwrap_err().code, "spend_check_unavailable");
    assert_eq!(now.elapsed(), std::time::Duration::ZERO);
    assert_eq!(fake.asked().len(), 2);
    assert!(fake.releases.lock().unwrap().is_empty());
    assert!(!f
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.account_for"));
    let jobs: i64 = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT count(*) FROM jobs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(jobs, 0);
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_outage_leaving_during_routing_keeps_the_accepted_job_and_its_identity() {
    use crate::peers::{PeerError, PeerTransport, RoutingClient};
    use tokio::sync::Notify;

    struct PausedAdmission {
        routing: RoutingPeerFake,
        asked: Arc<Notify>,
        reply: Arc<Notify>,
    }

    #[async_trait]
    impl PeerTransport for PausedAdmission {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
            let result = self.routing.call(method, params).await;
            if method == "route.account_for" {
                self.asked.notify_one();
                self.reply.notified().await;
            }
            result
        }
    }

    let fake = Fake::new([Verdict::allow_with_hold("job-hold", 500_000)]).with_limits();
    let asked = Arc::new(Notify::new());
    let reply = Arc::new(Notify::new());
    let engine = transcribing();
    let f = Fixture::with_options(
        engine.clone(),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            budget: fake.client(),
            ..Default::default()
        },
        |routing| {
            RoutingClient::new(Arc::new(PausedAdmission {
                routing,
                asked: asked.clone(),
                reply: reply.clone(),
            }))
        },
    )
    .await;
    price_audio(&f);
    let handler = crate::service::Handler::new(f.services.clone());
    let (disconnect, gone) = tokio::sync::oneshot::channel();
    let mut submit =
        Box::pin(
            handler.submit_from_request("alice", None, false, json!(request()), async {
                gone.await.unwrap();
            }),
        );
    tokio::select! {
        result = &mut submit => panic!("expected routing to wait, got {result:?}"),
        _ = asked.notified() => {},
    }
    disconnect.send(()).unwrap();
    assert!(futures_util::poll!(&mut submit).is_pending());
    reply.notify_one();
    let accepted: SubmitAnswer = serde_json::from_value(submit.await.unwrap()).unwrap();
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    assert_eq!(f.status(&accepted.job_id).await.status.as_str(), "done");
    assert_eq!(f.submit().await, accepted.job_id);
    assert_eq!(
        f.peer
            .calls()
            .iter()
            .filter(|(method, _)| method == "route.account_for")
            .count(),
        1
    );
    assert!(fake.releases.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_submit_and_key_retry_the_same_question_before_paid_work() {
    let fake = Fake::new([
        Verdict::wait(250),
        Verdict::wait(250),
        Verdict::allow_with_hold("fixture-hold", 500_000),
        Verdict::wait(250),
        Verdict::wait(250),
        Verdict::allow_with_hold("fixture-hold", 500_000),
    ])
    .with_several_keys();
    let engine = transcribing();
    let f = fixture(engine.clone(), &fake, false).await;
    price_audio(&f);
    add_second_key(&f).await;
    let jobs = f.services.jobs.clone();
    let submit = tokio::spawn(async move { jobs.submit("alice", request()).await });
    fake.wait_for_calls(2).await;
    assert!(!submit.is_finished());
    assert!(!f
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.account_for"));
    submit.await.unwrap().unwrap();
    fake.wait_for_calls(5).await;
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    fake.wait_for_calls(6).await;
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    let asked = fake.asked();
    assert_eq!(asked.len(), 6);
    assert!(asked[..3].iter().all(|question| question == &asked[0]));
    let mut keyed = asked[0].clone();
    keyed["credential_id"] = json!("fixture-credential");
    assert!(asked[3..].iter().all(|question| question == &keyed));
    let entries = f.entries().await;
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "done");
    assert_eq!(record["budget_request_id"], asked[0]["request_id"]);
    // The owner settles sent work from usage instead of releasing the hold.
    assert!(fake.releases.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_key_timeout_does_not_send_and_gives_back_the_original_hold() {
    let fake = Fake::new(
        std::iter::once(Verdict::allow_with_hold("fixture-hold", 500_000))
            .chain(std::iter::repeat_with(|| Verdict::wait(5_000)).take(8)),
    )
    .with_several_keys();
    let engine = transcribing();
    let f = fixture(engine.clone(), &fake, false).await;
    price_audio(&f);
    add_second_key(&f).await;
    let id = f.submit().await;
    fake.wait_for_calls(2).await;
    let started = tokio::time::Instant::now();
    let failure = tokio::time::timeout(std::time::Duration::from_secs(31), async {
        loop {
            f.settle().await;
            if let Some(failure) = f.status(&id).await.failure {
                break failure;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(30));
    assert_eq!(failure.code, "spending_unsettled");
    assert_eq!(failure.retry_after_ms, Some(5_000));
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
    assert_eq!(*fake.releases.lock().unwrap(), ["fixture-hold"]);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_job_checks_before_admission_and_repeats_the_same_question() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let engine = transcribing();
    let budget = fake.client();
    fill_outage_allowance(&budget).await;
    let f = fixture_with_budget(engine.clone(), budget, false).await;
    price_audio(&f);
    let started = tokio::time::Instant::now();
    let jobs = f.services.jobs.clone();
    let first = tokio::spawn(async move { jobs.submit("alice", request()).await });
    fake.wait_for_calls(2).await;
    let jobs = f.services.jobs.clone();
    let duplicate = tokio::spawn(async move { jobs.submit("alice", request()).await });
    tokio::task::yield_now().await;
    assert!(!first.is_finished());
    assert!(!duplicate.is_finished());
    assert_eq!(fake.asked().len(), 2);
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
    fake.reply(Verdict::allow());
    let first = first.await.unwrap().unwrap();
    let duplicate = duplicate.await.unwrap().unwrap();
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(1));
    assert_eq!(first.job_id, duplicate.job_id);
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    let questions = fake.asked();
    assert_eq!(questions.len(), 3);
    assert_eq!(questions[1], questions[2]);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_job_timeout_at_submission_or_key_check_does_not_send_or_bill() {
    for selected_key_check in [false, true] {
        let fake = if selected_key_check {
            Fake::new([Verdict::allow_with_hold("fixture-hold", 500_000)])
        } else {
            Fake::new([Answer::Absent])
        }
        .with_limits()
        .stays_away();
        let engine = transcribing();
        let budget = fake.client();
        if !selected_key_check {
            fill_outage_allowance(&budget).await;
        }
        let f = fixture_with_budget(engine.clone(), budget.clone(), false).await;
        price_audio(&f);
        if selected_key_check {
            add_second_key(&f).await;
        }
        let started = tokio::time::Instant::now();
        if selected_key_check {
            f.services
                .jobs
                .set_model_available("fixture-model", false)
                .await
                .unwrap();
            let id = f.submit().await;
            fill_outage_allowance(&budget).await;
            f.services
                .jobs
                .set_model_available("fixture-model", true)
                .await
                .unwrap();
            let failure = tokio::time::timeout(std::time::Duration::from_secs(61), async {
                loop {
                    f.settle().await;
                    if let Some(failure) = f.status(&id).await.failure {
                        break failure;
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(failure.code, "spend_check_unavailable");
            assert_eq!(failure.retry_after_ms, Some(5000));
            assert_eq!(*fake.releases.lock().unwrap(), ["fixture-hold"]);
            assert_eq!(f.observations()[0]["kind"], "run_finished");
        } else {
            let refusal = f
                .services
                .jobs
                .submit("alice", request())
                .await
                .unwrap_err();
            assert_eq!(refusal.code, "spend_check_unavailable");
            assert_eq!(refusal.detail.retry_after_ms, Some(5000));
            assert!(fake.releases.lock().unwrap().is_empty());
        }
        let waited = if selected_key_check { 60 } else { 15 };
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(waited));
        assert!(f.key_calls().is_empty());
        assert!(engine.engine_inputs("fixture-model").is_empty());
        assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_no_limits_goes_on_at_once_for_a_job() {
    let fake = Fake::new([limits_none()]).with_limits().stays_away();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media.sqlite");
    let f = fixture_with_budget(transcribing(), fake.client().with_limits_file(&path), false).await;
    price_audio(&f);
    let now = tokio::time::Instant::now();
    f.submit().await;
    drop(f);
    let f = fixture_with_budget(transcribing(), fake.client().with_limits_file(&path), false).await;
    price_audio(&f);
    let mut again = request();
    again.client_job_id = "second-job".into();
    f.services.jobs.submit("alice", again).await.unwrap();
    assert_eq!(now.elapsed(), std::time::Duration::ZERO);
    assert_eq!(fake.asked().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_transcription_goes_on_after_one_unanswered_try_without_budget_id() {
    use colliculus_core::budget::{Attribution, BOUND};

    let fake = Fake::new([limits_set(), Answer::Slow])
        .with_limits()
        .stays_away();
    let budget = fake.client();
    budget
        .check(Attribution::default().request("remember-set".into(), Some(1), None))
        .await
        .unwrap();
    let engine = transcribing();
    let f = fixture_with_budget(engine.clone(), budget, false).await;
    price_audio(&f);
    let now = tokio::time::Instant::now();
    f.submit().await;
    assert_eq!(now.elapsed(), BOUND);
    f.settle().await;
    assert_eq!(fake.asked().len(), 2);
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    let usage = f.entries().await;
    let record = &usage["entries"][0]["record"];
    assert_eq!(record["status"], "done");
    assert!(record.get("budget_request_id").is_none());
    assert!(fake.releases.lock().unwrap().is_empty());
}

async fn priced_image(
    engine: Arc<ScriptedEngine>,
    budget: colliculus_core::budget::Budget,
) -> (Fixture, SubmitRequest) {
    use colliculus_core::catalog::{Pricing, Rate};

    let f = Fixture::with_options(
        engine,
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            image: true,
            budget,
            ..Default::default()
        },
        |peer| peer.client(),
    )
    .await;
    price_job(
        &f,
        Pricing {
            usd: [(
                "rate.output_image.per_image".into(),
                Rate {
                    units: 10,
                    exponent: 9,
                    per: 1,
                },
            )]
            .into(),
            ..Default::default()
        },
    );
    let request = SubmitRequest::new(
        "image-request".into(),
        Kind::Image,
        JobInput::Image(ImageInput::new("a shape".into()).with_size("small".into())),
        "fixture-model".into(),
    )
    .with_decision_id("fixture-decision".into());
    (f, request)
}

#[tokio::test(start_paused = true)]
async fn spend_outage_priced_image_submit_still_waits() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let engine = Arc::new(ScriptedEngine::new());
    let (f, request) = priced_image(engine.clone(), fake.client()).await;
    let now = tokio::time::Instant::now();
    let error = f.services.jobs.submit("alice", request).await.unwrap_err();
    assert_eq!(error.code, "spend_check_unavailable");
    assert_eq!(now.elapsed(), colliculus_core::budget::SUBMIT_WAIT);
    assert!(fake.asked().len() > 1);
    assert_eq!(fake.asked()[0]["est_cost_nanos"], 10);
    assert!(engine.engine_inputs("fixture-model").is_empty());
}

const UNANSWERED_SUBMIT: &str = concat!(
    r#"{"code":"spend_check_unavailable","detail":{"causes":[{"code":"spending_not_checked","group":"connection","started":"no"}],"class":"transient","retry_after_ms":5000},"#,
    r#""message":"Your spending limits can't be checked right now, because Spending Tracker isn't answering. Try again in a moment."}"#,
);

async fn submit_with_budget_refusal(
    refuse_bind: bool,
    then_silent: bool,
    causes: Option<Value>,
) -> Value {
    let mut body = json!({
        "code":"store_damaged", "message":"fixture store is damaged",
        "detail":{"class":"permanent", "retryable":false, "reason":"database_damaged"}
    });
    if let Some(causes) = causes {
        body["detail"]["causes"] = causes;
    }
    crate::service::with_budget_refusal(refuse_bind, then_silent, body, async |budget| {
        let (f, params) = priced_image(Arc::new(ScriptedEngine::new()), budget).await;
        let handler = crate::service::Handler::new(f.services.clone());
        handler.recover().await.unwrap();
        let request = json!({"method":"media.submit", "params":params});
        error_frame(
            handler
                .request_as("reserved:callosum", &serde_json::to_vec(&request).unwrap())
                .await,
        )
    })
    .await
}

fn database_damage() -> Value {
    json!({"code":"database_damaged", "group":"disk"})
}

fn expected_submit_with_causes(origins: impl IntoIterator<Item = Value>) -> Value {
    let mut expected = serde_json::from_str::<Value>(UNANSWERED_SUBMIT).unwrap();
    expected["detail"]["causes"]
        .as_array_mut()
        .unwrap()
        .extend(origins.into_iter().map(|mut origin| {
            origin["module"] = json!("astrocyte");
            origin
        }));
    expected
}

#[tokio::test]
async fn spend_owner_refusal_causes_from_call_reach_submit() {
    let origin = database_damage();
    let error = submit_with_budget_refusal(false, false, Some(json!([origin]))).await;
    assert_eq!(error, expected_submit_with_causes([origin]));
}

#[tokio::test]
async fn spend_owner_refusal_causes_from_bind_reach_submit() {
    let origin = database_damage();
    let error = submit_with_budget_refusal(true, false, Some(json!([origin]))).await;
    assert_eq!(error, expected_submit_with_causes([origin]));
}

#[tokio::test]
async fn spend_owner_refusal_causes_missing_keeps_submit_bytes() {
    let error = submit_with_budget_refusal(false, false, None).await;
    assert_eq!(error.to_string(), UNANSWERED_SUBMIT);
}

#[tokio::test]
async fn spend_owner_refusal_causes_skip_bad_entries_and_bound_the_list() {
    let mut origins = vec![database_damage()];
    origins.extend(
        (1..=cortexkit_causes::MAX_CAUSES)
            .map(|i| json!({"code":format!("extra_{i}"), "group":"disk"})),
    );
    let mut wire = origins.clone();
    wire.insert(0, json!({"code":"no_group"}));
    wire.insert(2, json!(false));
    let error = submit_with_budget_refusal(false, false, Some(json!(wire))).await;
    origins.truncate(cortexkit_causes::MAX_CAUSES - 1);
    assert_eq!(error, expected_submit_with_causes(origins));
}

#[tokio::test]
async fn spend_owner_refusal_causes_are_not_reused_after_a_timeout() {
    let error = submit_with_budget_refusal(false, true, Some(json!([database_damage()]))).await;
    assert_eq!(error.to_string(), UNANSWERED_SUBMIT);
}

#[tokio::test]
async fn spend_limit_sample_with_several_keys_the_question_is_repeated_for_the_chosen_one() {
    // The first answer has no hold, because no other limit applies.
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::allow_with_hold("example-key-hold", 500_000),
    ]);
    let engine = transcribing();
    let f = fixture(engine.clone(), &fake, false).await;
    price_audio(&f);
    add_second_key(&f).await;
    f.submit().await;
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    let asked = fake.asked();
    assert_eq!(asked.len(), 2);
    assert!(asked[0].get("credential_id").is_none());
    let mut repeat = asked[0].clone();
    repeat["credential_id"] = json!("fixture-credential");
    assert_eq!(asked[1], repeat);
    let entries = f.entries().await;
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "done");
    assert_eq!(record["budget_request_id"], asked[0]["request_id"]);
    // What was sent is settled against its usage, not released.
    assert!(fake.releases.lock().unwrap().is_empty());
    let id = asked[0]["request_id"].as_str().unwrap();
    let wire = fake.wire.lock().unwrap();
    astro_sample("two-keys-room", &wire, id, 105, None);
}

#[tokio::test]
async fn budget_other_key_voice_message_uses_only_the_replacement() {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Refuse {
            limit: key_limit("fixture-credential"),
        },
        Verdict::allow_with_hold("moving-hold", 500_000),
    ]);
    let engine = transcribing();
    let f = Fixture::with_options(
        engine.clone(),
        "fixture",
        Config::default(),
        FixtureOptions {
            declared: true,
            budget: fake.client(),
            ..Default::default()
        },
        |peer| {
            peer.offer_other_key();
            peer.client()
        },
    )
    .await;
    price_audio(&f);
    add_second_key(&f).await;
    f.vault.allow_default_for("second-reference");
    let id = f.submit().await;
    f.settle().await;
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    assert_eq!(f.key_calls().len(), 1);
    let asked = fake.asked();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[2]["credential_id"], "second-reference");
    assert_eq!(asked[0]["request_id"], asked[2]["request_id"]);
    assert_eq!(f.routing_fake.unused_admissions(), [format!("{id}/1")]);
    let entries = f.entries().await;
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["credential_ref"], "second-reference");
    let started = f
        .observations()
        .into_iter()
        .find(|observation| observation["kind"] == "admission_started")
        .unwrap();
    assert_ne!(started["admission_id"], format!("{id}/1"));
}

#[tokio::test]
async fn budget_other_key_voice_message_stops_on_exhaustion_wider_limit_or_pending() {
    use crate::budget::tests::OtherKeyDenial as Denial;
    let mut baseline = None;
    for (offered, denial) in Denial::CASES {
        let engine = transcribing();
        let fake = Fake::new(
            std::iter::once(Verdict::allow()).chain(denial.verdicts("fixture-credential")),
        );
        let f = Fixture::with_options(
            engine.clone(),
            "fixture",
            Config::default(),
            FixtureOptions {
                declared: true,
                budget: fake.client(),
                ..Default::default()
            },
            |peer| {
                if offered {
                    peer.offer_other_key();
                }
                peer.client()
            },
        )
        .await;
        price_audio(&f);
        add_second_key(&f).await;
        let id = f.submit().await;
        f.settle().await;
        let failure = f.status(&id).await.failure.unwrap();
        let (routes, checks) = denial.questions(offered);
        assert_eq!(
            f.peer
                .calls()
                .iter()
                .filter(|(method, _)| method == "route.account_for")
                .count(),
            routes
        );
        assert_eq!(fake.asked().len(), checks + 1);
        match (offered, denial) {
            (false, _) => baseline = Some(serde_json::to_vec(&failure).unwrap()),
            (true, Denial::Exhausted) => {
                assert_eq!(Some(serde_json::to_vec(&failure).unwrap()), baseline)
            }
            (_, Denial::Wider) => assert_eq!(failure.detail.unwrap()["scope"], "overall"),
            (_, Denial::Pending) => assert_eq!(failure.detail.unwrap()["card_id"], "fixture-card"),
        }
        assert!(f.key_calls().is_empty());
        assert!(engine.engine_inputs("fixture-model").is_empty());
    }
}

#[tokio::test]
async fn spend_limit_sample_a_limit_on_the_chosen_key_ends_the_job_before_its_key_is_read() {
    let fake = Fake::new([
        Verdict::allow_with_hold("example-job-hold", 500_000),
        Verdict::Refuse {
            limit: key_limit("fixture-credential"),
        },
    ]);
    let engine = transcribing();
    let f = fixture(engine.clone(), &fake, false).await;
    price_audio(&f);
    add_second_key(&f).await;
    let id = f.submit().await;
    f.settle().await;
    let status = f.status(&id).await;
    let failure = status.failure.as_ref().unwrap();
    assert_eq!(failure.code, "spend_limit_reached");
    assert_eq!(failure.detail.as_ref().unwrap()["id"], "fixture-credential");
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert!(f.entries().await["entries"].as_array().unwrap().is_empty());
    let kinds: Vec<_> = f
        .observations()
        .iter()
        .map(|event| event["kind"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(kinds, ["run_finished"]);
    assert_eq!(*fake.releases.lock().unwrap(), ["example-job-hold"]);
    let asked = fake.asked();
    assert_eq!(asked.len(), 2);
    let request_id = asked[0]["request_id"].as_str().unwrap();
    astro_sample(
        "two-keys-no-room",
        &fake.wire.lock().unwrap(),
        request_id,
        106,
        None,
    );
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
    sample(
        "voice-message-key-limit.json",
        json!({
            "request":{"method":"media.status","params":{"job_id":"example-job"}},
            "frame":"response", "answer":status,
        }),
    );
}

#[tokio::test(start_paused = true)]
async fn a_job_goes_on_if_the_question_about_its_key_gets_no_answer() {
    for unanswered in [Answer::Absent, Answer::Slow] {
        let first = Verdict::allow_with_hold("example-job-hold", 500_000);
        let fake = Fake::new([first.into(), unanswered]);
        let engine = transcribing();
        let f = fixture(engine.clone(), &fake, false).await;
        add_second_key(&f).await;
        let id = f.submit().await;
        // Let the verdict's Tokio deadline elapse while the runner settles.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while f.status(&id).await.status.as_str() != "done" {
                f.settle().await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(fake.asked().len(), 2);
        assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
        let entries = f.entries().await;
        let record = &entries["entries"][0]["record"];
        assert_eq!(record["status"], "done");
        assert_eq!(record["budget_request_id"], fake.asked()[0]["request_id"]);
    }
}

fn voice_message() -> Value {
    let audio = "UklGRiwAAABXQVZFZm10IBAAAAABAAEAQB8AAIA+AAACABAAZGF0YQgAAAAAALAEUPsAAA==";
    let bytes = STANDARD.decode(audio).unwrap();
    json!({"method":"media.submit","params":{
        "client_job_id":"sample-voice-message", "model":"fixture-model", "kind":"transcribe",
        "decision_id":"fixture-decision", "agent_id":"untrusted-body-agent",
        "input":{"audio":{"mime":"audio/wav","bytes":bytes.len(),"data":audio,"sha256":format!("{:x}", Sha256::digest(&bytes))}}
    }})
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_sample_voice_message_is_refused_before_any_job_or_admission() {
    let fake = Fake::new(std::iter::repeat_with(|| Verdict::wait(5_000)).take(4)).taking_unpriced();
    let engine = transcribing();
    let f = fixture(engine.clone(), &fake, false).await;
    let handler = crate::service::Handler::new(f.services.clone());
    handler.recover().await.unwrap();
    let request = voice_message();
    let started = tokio::time::Instant::now();
    let error = error_frame(
        handler
            .request_as("reserved:callosum", &serde_json::to_vec(&request).unwrap())
            .await,
    );
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(15));
    assert_eq!(error["code"], "spending_unsettled");
    assert_eq!(error["detail"]["retry_after_ms"], 5000);
    let asked = fake.asked();
    assert_eq!(asked.len(), 3);
    assert!(asked.iter().all(|question| question == &asked[0]));
    let jobs: i64 = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT count(*) FROM jobs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(jobs, 0);
    assert!(!f
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.account_for"));
    assert!(fake.releases.lock().unwrap().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    sample(
        "voice-message-unsettled.json",
        json!({"request":request,"frame":"error","answer":error}),
    );
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_voice_message_is_refused_if_its_limits_cannot_be_checked() {
    use colliculus_core::budget::{Attribution, CheckRefusal};

    let fake = Fake::new([Answer::Absent, refused().into()])
        .with_limits()
        .stays_away();
    let budget = fake.client();
    fill_outage_allowance(&budget).await;
    // The sample's audio is shorter than a millisecond and estimates to zero.
    // A previous refusal keeps even that request from using the allowance.
    assert!(matches!(
        budget
            .check(Attribution::default().request("at-limit".into(), Some(1), None))
            .await,
        Err(CheckRefusal::Limit(_))
    ));
    let f = fixture_with_budget(Arc::new(ScriptedEngine::new()), budget, false).await;
    price_audio(&f);
    let Fixture {
        services,
        directory: _directory,
        ..
    } = f;
    let handler = crate::service::Handler::new(services);
    handler.recover().await.unwrap();
    let request = voice_message();
    let error = error_frame(
        handler
            .request_as("reserved:callosum", &serde_json::to_vec(&request).unwrap())
            .await,
    );
    assert_eq!(error["code"], "spend_check_unavailable");
    let published = contract_sample("spend-check-unavailable.json");
    let refusal = &published["request_refusal"];
    assert_eq!(error["code"], refusal["code"]);
    assert_eq!(error["detail"]["class"], refusal["detail"]["class"]);
    sample(
        "voice-message-not-checked.json",
        json!({"request":request,"frame":"error","answer":error}),
    );
}

#[tokio::test]
async fn spend_limit_sample_voice_message_is_refused_before_any_paid_work() {
    let not_synced = Verdict::Refuse { limit: unsynced() };
    let fake = Fake::new([refused(), pending(), not_synced]);
    let engine = Arc::new(ScriptedEngine::new());
    let Fixture {
        services,
        peer,
        vault,
        directory: _directory,
        ..
    } = fixture(engine.clone(), &fake, false).await;
    let handler = crate::service::Handler::new(services);
    handler.recover().await.unwrap();
    let request = voice_message();
    for (name, limit, card) in [
        ("voice-message-refused.json", limit(), None),
        (
            "voice-message-card.json",
            limit(),
            Some("card-voice-message"),
        ),
        ("voice-message-refused-unsynced.json", unsynced(), None),
    ] {
        let error = error_frame(
            handler
                .request_as("reserved:callosum", &serde_json::to_vec(&request).unwrap())
                .await,
        );
        assert_eq!(error["code"], "spend_limit_reached");
        assert_eq!(error["detail"]["limit"], json!(limit));
        assert_eq!(error["detail"].get("card_id").and_then(Value::as_str), card);
        sample(
            name,
            json!({"request":request,"frame":"error","answer":error}),
        );
    }
    let requests = fake.requests.lock().unwrap();
    assert!(requests.iter().all(|request| request.agent_id.is_none()
        && request.project_id.is_none()
        && request.decision_id.as_deref() == Some("fixture-decision")
        // The account has one key, so its limit is checked with the first question.
        && request.credential_id.as_deref() == Some("fixture-credential")));
    assert!(!peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.account_for"));
    assert!(vault
        .calls()
        .iter()
        .all(|call| matches!(call, VaultCall::List | VaultCall::Watch)));
    assert!(engine.engine_inputs("fixture-model").is_empty());
}

#[tokio::test]
async fn only_matching_pending_batch_retries_reuse_the_budget_id() {
    let fake = Fake::new([
        pending(),
        refused(),
        refused(),
        Verdict::allow_with_hold("batch-hold", 500_000),
    ]);
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
    );
    let f = fixture(engine.clone(), &fake, false).await;
    let original = request();
    let mut changed = original.clone();
    let JobInput::Transcribe(input) = &mut changed.input else {
        panic!("expected a recording");
    };
    let mut other = wav();
    *other.last_mut().unwrap() = 1;
    input.audio.sha256 = format!("{:x}", Sha256::digest(&other));
    input.audio.data = Some(STANDARD.encode(other));
    for req in [original.clone(), changed.clone(), changed] {
        assert_eq!(
            f.services.jobs.submit("alice", req).await.unwrap_err().code,
            "spend_limit_reached"
        );
    }
    assert_eq!(
        f.store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        0
    );
    let accepted = f.services.jobs.submit("alice", original).await.unwrap();
    f.settle().await;
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 4);
    assert_ne!(requests[0].request_id, requests[1].request_id);
    assert_ne!(requests[1].request_id, requests[2].request_id);
    assert_eq!(requests[0].request_id, requests[3].request_id);
    let entries = f.entries().await;
    assert_eq!(entries["entries"][0]["record"]["job_id"], accepted.job_id);
    assert_eq!(
        entries["entries"][0]["record"]["budget_request_id"],
        requests[0].request_id
    );
    assert_eq!(
        f.store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT budget_request_id FROM jobs WHERE id=?1",
                [&accepted.job_id],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
        requests[0].request_id
    );
    assert_eq!(engine.engine_inputs("fixture-model").len(), 1);
    assert!(
        fake.releases.lock().unwrap().is_empty(),
        "sent work is settled against usage"
    );
}

#[tokio::test]
async fn absent_and_slow_budget_peer_proceed_but_unsent_jobs_release_any_hold() {
    let fake = Fake::new([
        Answer::Absent,
        Answer::Slow,
        Verdict::allow_with_hold("never-sent", 500_000).into(),
    ]);
    let engine = Arc::new(ScriptedEngine::new());
    let f = fixture(engine.clone(), &fake, false).await;
    f.services
        .jobs
        .set_model_available("fixture-model", false)
        .await
        .unwrap();
    for n in 0..3 {
        let mut req = request();
        req.client_job_id = format!("fixture-{n}");
        let accepted = f.services.jobs.submit("alice", req).await.unwrap();
        f.services
            .jobs
            .cancel("alice", CancelRequest::new(accepted.job_id))
            .await
            .unwrap();
    }
    assert_eq!(
        f.peer
            .calls()
            .iter()
            .filter(|(method, _)| method == "route.account_for")
            .count(),
        3
    );
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
    assert_eq!(*fake.releases.lock().unwrap(), ["never-sent"]);
}

#[tokio::test]
async fn local_batch_job_does_not_contact_budget_owner() {
    let fake = Arc::new(Fake::default());
    let f = fixture(Arc::new(ScriptedEngine::new()), &fake, true).await;
    f.services
        .jobs
        .set_model_available("fixture-model", false)
        .await
        .unwrap();
    f.submit().await;
    assert!(fake.requests.lock().unwrap().is_empty());
    assert!(!f
        .peer
        .calls()
        .iter()
        .any(|(method, _)| method == "route.account_for"));
}

#[tokio::test(start_paused = true)]
async fn budget_hold_owner_change_completes_an_unsent_jobs_release() {
    let fake = Fake::new([Verdict::allow_with_hold("never-sent", 500_000)]);
    let budget = fake.client();
    let f = fixture_with_budget(Arc::new(ScriptedEngine::new()), budget.clone(), false).await;
    f.services
        .jobs
        .set_model_available("fixture-model", false)
        .await
        .unwrap();
    let id = f
        .services
        .jobs
        .submit("alice", request())
        .await
        .unwrap()
        .job_id;
    let stored = || -> Option<String> {
        f.store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT budget_hold_id FROM jobs WHERE id=?1",
                [&id],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(stored().as_deref(), Some("never-sent"));
    fake.replace_owner();
    budget.catalog_changed().await;
    f.services
        .jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    assert!(stored().is_none());
    assert!(fake.releases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn routing_refusal_releases_the_budget_hold_before_returning() {
    let fake = Fake::new([Verdict::allow_with_hold("release-on-refusal", 500_000)]);
    let engine = Arc::new(ScriptedEngine::new());
    let f = fixture(engine.clone(), &fake, false).await;
    f.routing_fake.refuse_admissions(
        json!({"code":"account_pool_exhausted","message":"no sign-in available","detail":{}}),
    );
    assert!(f.services.jobs.submit("alice", request()).await.is_err());
    assert_eq!(*fake.releases.lock().unwrap(), ["release-on-refusal"]);
    assert!(f.key_calls().is_empty());
    assert!(engine.engine_inputs("fixture-model").is_empty());
}

#[tokio::test]
async fn spend_limit_sample_astro_batch_pairs_sent_usage_and_releases_an_unsent_job() {
    let fake = Fake::new([
        Verdict::allow_with_hold("example-job-hold", 500_000),
        Verdict::allow_with_hold("example-unsent-hold", 500_000),
    ]);
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine("fixture-model", Script::new(vec![ScriptStep::Output(transcript("fixture"))])
        .with_measurements(vec![json!({"role":"input_audio","unit":"second","quantity":"1","measure":"billed","source":"vendor_reply"})]));
    let f = fixture(engine, &fake, false).await;
    price_audio(&f);
    f.submit().await;
    f.settle().await;
    f.services
        .jobs
        .set_model_available("fixture-model", false)
        .await
        .unwrap();
    let mut unsent = request();
    unsent.client_job_id = "example-cancelled-job".into();
    let answer = f.services.jobs.submit("alice", unsent).await.unwrap();
    f.services
        .jobs
        .cancel("alice", CancelRequest::new(answer.job_id))
        .await
        .unwrap();
    let entries = f.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    let usage: UsageRecord =
        serde_json::from_value(entries["entries"][0]["record"].clone()).unwrap();
    assert_eq!(usage.measurements[0].quantity, "1");
    let requests = fake.requests.lock().unwrap();
    let wire = fake.wire.lock().unwrap();
    assert_eq!(wire.len(), 3);
    assert_eq!(requests[0].est_cost_nanos, 100_000);
    assert_eq!(*fake.releases.lock().unwrap(), ["example-unsent-hold"]);
    astro_sample("job", &wire[..1], &requests[0].request_id, 101, Some(usage));
    astro_sample("unsent-job", &wire[1..], &requests[1].request_id, 102, None);
}

#[tokio::test]
async fn fail_open_batch_usage_does_not_claim_a_budget_allowance() {
    let fake = Fake::new([Answer::Absent]);
    let engine = Arc::new(ScriptedEngine::new());
    engine.script_engine(
        "fixture-model",
        Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
    );
    let f = fixture(engine, &fake, false).await;
    f.submit().await;
    f.settle().await;
    let entries = f.entries().await;
    let record = &entries["entries"][0]["record"];
    assert_eq!(record["status"], "done");
    assert!(record.get("budget_request_id").is_none());
}

#[tokio::test]
async fn a_job_without_a_known_price_asks_without_an_estimate_or_runs_unchecked() {
    for listed in [true, false] {
        let mut fake = Fake::new([Verdict::allow_with_hold("unpriced-hold", 500_000)]);
        if listed {
            fake = fake.taking_unpriced();
        }
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine(
            "fixture-model",
            Script::new(vec![ScriptStep::Output(transcript("fixture"))]),
        );
        let f = fixture(engine, &fake, false).await;
        forget_price(&f.store.lock().unwrap(), "fixture", "fixture-model");
        f.submit().await;
        f.settle().await;
        let entries = f.entries().await;
        let record = &entries["entries"][0]["record"];
        assert_eq!(record["status"], "done");
        assert_unpriced(&fake, usize::from(listed));
        let asked = fake.asked().pop();
        assert_eq!(
            record.get("budget_request_id"),
            asked.as_ref().map(|asked| &asked["request_id"])
        );
    }
}
