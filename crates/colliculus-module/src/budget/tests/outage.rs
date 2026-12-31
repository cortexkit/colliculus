use super::*;
use colliculus_core::budget::{self, LiveHold};
use cortexkit_role_budget::{MediaKind, MediaSpend, MediaUse};
use serde_json::json;
use std::time::Duration;
use subc_protocol::manifest::CapabilityDeclarations;
use tokio::time::{advance, Instant};

pub(crate) fn none() -> Answer {
    // The budget contract's verdict-allow-limits-none.json, in its reply envelope.
    Answer::Raw(json!({"result": {"decision":"allow","limits":"none"}}))
}

pub(crate) fn set() -> Answer {
    Answer::Raw(json!({"result": {"decision":"allow","limits":"set"}}))
}

pub(crate) async fn fill_outage_allowance(budget: &Budget) {
    assert_eq!(
        budget
            .check(eligible("fill-allowance", Some(500_000_000)))
            .await
            .unwrap(),
        Approval::Unavailable
    );
}

fn eligible(id: &str, price: Option<u64>) -> SpendCheck {
    Attribution::default()
        .request(id.into(), price, None)
        .with_outage_allowance(true)
}

#[tokio::test(start_paused = true)]
async fn spend_outage_allowance_grants_after_one_try_then_exhaustion_and_unknown_price_wait() {
    let fake = Fake::new([set(), Answer::Slow])
        .taking_unpriced()
        .with_limits()
        .stays_away();
    let budget = fake.client();
    budget.check(priced("remember-set")).await.unwrap();
    let id = "same-job";
    let now = Instant::now();
    let first = eligible(id, Some(500_000_000));
    assert_eq!(
        budget.check(first.clone()).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(now.elapsed(), budget::BOUND);
    assert_eq!(fake.asked().len(), 2);

    let now = Instant::now();
    assert_eq!(
        budget
            .check(first.with_key(Some("fixture-credential".into())))
            .await
            .unwrap(),
        Approval::Unavailable
    );
    assert_eq!(now.elapsed(), Duration::ZERO);
    assert_eq!(fake.asked().len(), 3);

    for (id, price) in [("over-budget", Some(1)), ("unknown", None)] {
        let now = Instant::now();
        let refused = budget
            .check_until(eligible(id, price), None, now + budget::SUBMIT_WAIT)
            .await
            .unwrap_err();
        assert_eq!(budget::refusal(&refused, 0).code, "spend_check_unavailable");
        assert_eq!(now.elapsed(), budget::SUBMIT_WAIT);
    }
    fake.reply(Verdict::allow());
    budget.check(priced("owner-back")).await.unwrap();
    let now = Instant::now();
    assert_eq!(
        budget.check(eligible(id, Some(500_000_000))).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(now.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_allowance_does_not_replace_a_card_or_unsettled_verdict() {
    let fake = Fake::new([set()]).with_limits().stays_away();
    let budget = fake.client();
    budget.check(priced("remember-set")).await.unwrap();
    let now = Instant::now();
    assert!(matches!(
        budget
            .check_until(
                eligible("card", Some(1)),
                Some(SPENDING_TRACKER),
                now + Duration::from_secs(2)
            )
            .await,
        Err(CheckRefusal::CardUnanswered(None))
    ));
    assert_eq!(now.elapsed(), Duration::from_secs(2));

    fake.reply(Verdict::wait(250));
    let count = fake.asked().len();
    let mut waiting = Box::pin(budget.check_until(
        eligible("unsettled", Some(1)),
        None,
        Instant::now() + Duration::from_secs(2),
    ));
    tokio::select! {
        _ = fake.wait_for_calls(count + 1) => {},
        _ = &mut waiting => panic!("the wait verdict must not finish the question"),
    }
    fake.reply(Verdict::allow());
    budget.check(priced("another-question")).await.unwrap();
    assert!(matches!(
        waiting.await,
        Err(CheckRefusal::SpendingUnsettled)
    ));
    assert_eq!(
        budget
            .check(eligible("fresh-question", Some(1)))
            .await
            .unwrap(),
        Approval::Unavailable
    );
}

#[tokio::test(start_paused = true)]
async fn spend_owner_refusal_causes_are_kept_for_an_unanswered_card() {
    let fake = Fake::new([Answer::Raw(json!({
        "code":"store_damaged", "message":"fixture store is damaged",
        "detail":{"causes":[{"code":"database_damaged", "group":"disk"}]}
    }))]);
    let error = fake
        .client()
        .check_until(
            priced("card"),
            Some(SPENDING_TRACKER),
            Instant::now() + Duration::from_millis(500),
        )
        .await
        .unwrap_err();
    assert_eq!(fake.asked().len(), 1);
    assert!(matches!(error, CheckRefusal::CardUnanswered(Some(_))));
    let refusal = budget::refusal(&error, 0);
    let causes = crate::causes::for_refusal(&refusal, Default::default()).unwrap();
    assert_eq!(
        json!(causes),
        json!([
            {"code":"spending_not_checked", "group":"connection", "started":"no"},
            {"code":"database_damaged", "group":"disk", "module":"astrocyte"}
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn spend_outage_last_live_question_after_refusal_cannot_use_allowance() {
    let fake = Fake::new([
        Verdict::allow_with_hold("checked-minute", 10),
        Verdict::Refuse { limit: limit() },
        Verdict::allow(),
    ])
    .with_limits()
    .stays_away();
    let budget = fake.client();
    let mut hold = LiveHold::start(&budget, eligible("call", Some(10)), None)
        .await
        .unwrap();
    hold.admitted(0);
    hold.extend(30_000).await.unwrap();
    assert_eq!(hold.next_at_ms(), 60_000);
    // Another allow reopens the allowance, but cannot override this call's refusal.
    budget.check(priced("other-question")).await.unwrap();
    assert!(matches!(
        hold.extend(60_000).await,
        Err(CheckRefusal::Limit(_))
    ));
    assert_eq!(fake.asked()[1], fake.asked()[3]);
    fill_outage_allowance(&budget).await;
    hold.release().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_allowance_keeps_the_last_granted_minute_and_same_hold() {
    for recover in [false, true] {
        let fake = Fake::new([Verdict::allow_with_hold("same-hold", 100_000_000)])
            .with_limits()
            .stays_away();
        let budget = fake.client();
        let mut hold = LiveHold::start(&budget, eligible("call", Some(100_000_000)), None)
            .await
            .unwrap();
        hold.admitted(0);
        for at in [30_000, 90_000, 150_000, 210_000, 270_000] {
            assert_eq!(hold.next_at_ms(), at);
            assert_eq!(hold.extend(at).await.unwrap(), None);
        }
        assert_eq!(hold.next_at_ms(), 330_000);
        hold.extend(330_000).await.unwrap();
        assert_eq!(hold.next_at_ms(), 331_000);
        let asked = fake.asked();
        for (i, request) in asked[1..].iter().enumerate() {
            assert_eq!(request["request_id"], format!("call:minute-{}", i + 1));
            assert_eq!(request["hold_id"], "same-hold");
        }
        assert_eq!(asked.len(), 7);
        if recover {
            fake.reply(Verdict::allow_with_hold("same-hold", 100_000_000));
            hold.extend(345_000).await.unwrap();
            assert_eq!(fake.asked().last(), asked.last());
            assert_eq!(hold.next_at_ms(), 390_000);
            hold.extend(390_000).await.unwrap();
            assert_eq!(hold.next_at_ms(), 450_000);
            assert_eq!(
                budget
                    .check(eligible("new-outage", Some(400_000_000)))
                    .await
                    .unwrap(),
                Approval::Unavailable
            );
        } else {
            hold.extend(359_999).await.unwrap();
            assert_eq!(hold.next_at_ms(), 360_000);
            let ended = hold.extend(360_000).await.unwrap_err();
            assert_eq!(
                budget::failure(&ended, 360_000).code,
                "spend_check_unavailable"
            );
        }
        hold.release().await;
        assert_eq!(*fake.releases.lock().unwrap(), ["same-hold"]);
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_allowance_counts_minutes_without_a_hold_and_preserves_usage_id() {
    for recover in [false, true] {
        let fake = Fake::new([set()]).with_limits().stays_away();
        let budget = fake.client();
        budget.check(priced("remember-set")).await.unwrap();
        let mut hold =
            LiveHold::start(&budget, eligible("first-question", Some(150_000_000)), None)
                .await
                .unwrap();
        assert_eq!(hold.usage_id(), None);
        hold.admitted(0);
        for at in [30_000, 90_000] {
            assert_eq!(hold.next_at_ms(), at);
            hold.extend(at).await.unwrap();
        }
        assert_eq!(hold.next_at_ms(), 150_000);
        assert_eq!(hold.extend(150_000).await.unwrap(), None);
        assert_eq!(
            hold.next_at_ms(),
            151_000,
            "the next minute does not fit, but grace remains"
        );
        if recover {
            fake.reply(Verdict::allow_with_hold("first-hold", 150_000_000));
            assert_eq!(hold.extend(151_000).await.unwrap(), Some("first-question"));
            assert_eq!(hold.usage_id(), Some("first-question"));
        } else {
            assert_eq!(hold.extend(299_999).await.unwrap(), None);
            assert!(matches!(
                hold.extend(300_000).await,
                Err(CheckRefusal::Unavailable(None))
            ));
        }
        let asked = fake.asked();
        assert_eq!(asked.len(), 6);
        assert!(asked[1..].iter().all(|question| question == &asked[1]));
        hold.release().await;
        assert_eq!(fake.releases.lock().unwrap().len(), usize::from(recover));
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_none_goes_on_after_restart_but_missing_or_damaged_word_waits() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("media.sqlite");
    let fake = Fake::new([none()]).with_limits().stays_away();
    let budget = fake.client().with_limits_file(&db);
    assert_eq!(
        budget.check(priced("remember-none")).await.unwrap(),
        Approval::Allowed(None)
    );
    drop(budget);

    let start = Instant::now();
    let budget = fake.client().with_limits_file(&db);
    assert_eq!(
        budget.check(priced("after-restart")).await.unwrap(),
        Approval::Unavailable
    );
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(fake.asked().len(), 2);

    let file = db.with_extension("sqlite.limits");
    std::fs::remove_file(&file).unwrap();
    for damaged in [false, true] {
        if damaged {
            std::fs::write(&file, b"{torn json").unwrap();
        }
        let budget = fake.client().with_limits_file(&db);
        let started = Instant::now();
        let error = budget.check(priced("unknown-word")).await.unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(60));
        let mut vector = contract_sample("spend-check-unavailable.json")["request_refusal"].clone();
        vector["message"] = json!(budget::CHECK_UNAVAILABLE_MESSAGE);
        vector["detail"]["retry_after_ms"] = json!(5000);
        assert_eq!(
            serde_json::to_value(budget::refusal(&error, 0)).unwrap(),
            vector
        );
        assert!(fake.releases.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_catalog_wakes_a_waiter_before_the_fifteen_second_pause() {
    let fake = Fake::new([set()]).with_limits().stays_away();
    let budget = fake.client();
    budget.check(priced("remember-set")).await.unwrap();
    let asked = priced("waiting");
    let worker = tokio::spawn({
        let budget = budget.clone();
        async move { budget.check(asked).await }
    });
    fake.wait_for_calls(2).await;
    for (count, pause) in [(3, 1), (4, 2), (5, 4), (6, 8)] {
        advance(Duration::from_secs(pause)).await;
        fake.wait_for_calls(count).await;
    }
    assert!(!worker.is_finished());
    let now = Instant::now();
    fake.reply(Verdict::allow_with_hold("fixture-hold", 500_000));
    budget.catalog_changed().await;
    assert_eq!(
        worker.await.unwrap().unwrap(),
        Approval::Allowed(Some(Hold::legacy("fixture-hold")))
    );
    assert_eq!(now.elapsed(), Duration::ZERO);
    let asked = fake.asked();
    assert_eq!(asked.len(), 7);
    assert!(asked[1..].iter().all(|question| question == &asked[1]));
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_first_question_has_ten_seconds_and_stops_with_the_module() {
    let fake = Fake::new([Answer::Absent]).with_limits().stays_away();
    let budget = fake.client();
    let now = Instant::now();
    assert!(matches!(
        LiveHold::start(&budget, priced("wait-ten"), None).await,
        Err(CheckRefusal::Unavailable(None))
    ));
    assert_eq!(now.elapsed(), Duration::from_secs(10));

    let count = fake.asked().len();
    let worker = tokio::spawn({
        let budget = budget.clone();
        async move { LiveHold::start(&budget, priced("stop-now"), None).await }
    });
    fake.wait_for_calls(count + 1).await;
    let now = Instant::now();
    budget.stop_waits();
    assert!(matches!(
        worker.await.unwrap(),
        Err(CheckRefusal::Unavailable(None))
    ));
    assert_eq!(now.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_grace_reuses_the_unanswered_extension_and_keeps_one_hold() {
    let fake = Fake::new([Verdict::allow_with_hold("same-hold", 999_999)])
        .with_limits()
        .stays_away();
    let budget = fake.client();
    let mut hold = LiveHold::start(&budget, priced("base"), None)
        .await
        .unwrap();
    hold.admitted(0);
    let now = Instant::now();
    assert_eq!(hold.extend(60_000).await.unwrap(), None);
    assert_eq!(now.elapsed(), Duration::ZERO);
    fake.reply(Verdict::allow_with_hold("same-hold", 999_999));
    hold.extend(120_000).await.unwrap();
    let questions = fake.asked();
    assert_eq!(questions[1], questions[2]);
    for minute in [180_000, 240_000, 300_000, 360_000] {
        hold.extend(minute).await.unwrap();
    }
    assert!(matches!(
        hold.extend(420_000).await,
        Err(CheckRefusal::Unavailable(None))
    ));
    assert!(fake.releases.lock().unwrap().is_empty());
    hold.release().await;
    assert_eq!(*fake.releases.lock().unwrap(), ["same-hold"]);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_wait_cannot_run_past_the_outage_grace() {
    let fake = Fake::new([Verdict::allow_with_hold("same-hold", 999_999)])
        .with_limits()
        .stays_away();
    let mut hold = LiveHold::start(&fake.client(), priced("base"), None)
        .await
        .unwrap();
    hold.admitted(0);
    for now in [30_000, 90_000, 150_000, 210_000] {
        hold.extend(now).await.unwrap();
    }
    fake.reply(Verdict::wait(5_000));
    hold.extend(285_000).await.unwrap();
    assert_eq!(hold.next_at_ms(), 290_000);
    fake.reply(Verdict::wait(5_000));
    hold.extend(299_999).await.unwrap();
    assert_eq!(hold.next_at_ms(), 300_000);
    assert!(matches!(
        hold.extend(300_000).await,
        Err(CheckRefusal::SpendingUnsettled)
    ));
    hold.release().await;
    assert_eq!(*fake.releases.lock().unwrap(), ["same-hold"]);
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_wait_after_ten_unchecked_minutes_gets_thirty_seconds() {
    let fake = Fake::new([none()]).with_limits().stays_away();
    let mut hold = LiveHold::start(&fake.client(), priced("base"), None)
        .await
        .unwrap();
    hold.admitted(0);
    for now in (30_000..=570_000).step_by(60_000) {
        assert_eq!(hold.next_at_ms(), now);
        hold.extend(now).await.unwrap();
    }
    assert_eq!(hold.next_at_ms(), 630_000);
    fake.reply(Verdict::wait(5_000));
    hold.extend(630_000).await.unwrap();
    for now in (635_000..660_000).step_by(5_000) {
        assert_eq!(hold.next_at_ms(), now);
        fake.reply(Verdict::wait(5_000));
        hold.extend(now).await.unwrap();
    }
    assert_eq!(hold.next_at_ms(), 660_000);
    assert!(matches!(
        hold.extend(660_000).await,
        Err(CheckRefusal::SpendingUnsettled)
    ));
    assert!(fake.releases.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_tracker_installed_during_a_long_call_gets_its_five_minutes() {
    // An owner that nobody has here yet, and later one that doesn't answer.
    let fake = Fake::new([Verdict::allow()]).stays_away();
    let mut hold = LiveHold::start(&fake.client(), priced("base"), None)
        .await
        .unwrap();
    hold.admitted(0);
    for now in (30_000..=570_000).step_by(60_000) {
        hold.extend(now).await.unwrap();
    }
    let _ = fake.clone().with_limits();
    for now in (630_000..=810_000).step_by(60_000) {
        hold.extend(now).await.unwrap();
    }
    assert!(matches!(
        hold.extend(870_000).await,
        Err(CheckRefusal::Unavailable(None))
    ));
}

#[tokio::test(start_paused = true)]
async fn spend_outage_a_disabled_budget_owner_is_absent_but_a_restarting_one_is_not() {
    let mut owner = ModuleEntry::new("fixture-owner", vec![], vec![]);
    owner.capabilities = Some(CapabilityDeclarations {
        provides: vec![CONTRACT.into()],
        requires: vec![],
        must_never_reach: vec![],
    });
    owner.state = Some(CatalogState::Restarting);
    assert!(!catalog_status(std::slice::from_ref(&owner), Some(true)).no_enabled_owner);
    owner.configured_enabled = Some(false);
    assert!(catalog_status(std::slice::from_ref(&owner), Some(true)).no_enabled_owner);
    assert!(!catalog_status(&[owner], Some(false)).no_enabled_owner);
    assert!(catalog_status(&[], Some(true)).no_enabled_owner);
}

#[test]
fn spend_outage_only_starting_modules_with_unknown_declarations_make_a_complete_list_incomplete() {
    let mut module = ModuleEntry::new("fixture-owner", vec![], vec![]);
    let classify = |module, complete| {
        let status = catalog_status(&[module], complete);
        cortexkit_role_budget::OwnerCatalog::from_response(
            status.has_provider,
            status.complete,
            None,
        )
    };
    use cortexkit_role_budget::{CatalogAnswer, OwnerCatalog};
    for (state, starting) in [
        (CatalogState::Starting, true),
        (CatalogState::Restarting, true),
        (CatalogState::Stopped, false),
        (CatalogState::Disabled, false),
        (CatalogState::Failed, false),
        (CatalogState::Running, false),
    ] {
        module.state = Some(state);
        module.configured_enabled = Some(true);
        assert_eq!(
            catalog_status(std::slice::from_ref(&module), Some(true)).complete,
            Some(!starting)
        );
        assert_eq!(
            classify(module.clone(), Some(true)),
            if starting {
                OwnerCatalog::IncompleteOrUnreachable { last: None }
            } else {
                OwnerCatalog::Definite(CatalogAnswer::CompleteWithoutProvider)
            },
        );
        module.configured_enabled = Some(false);
        assert_eq!(
            classify(module.clone(), Some(true)),
            OwnerCatalog::Definite(CatalogAnswer::CompleteWithoutProvider)
        );
    }
    module.state = Some(CatalogState::Starting);
    module.configured_enabled = Some(true);
    module.capabilities = Some(CapabilityDeclarations {
        provides: Vec::new(),
        requires: Vec::new(),
        must_never_reach: Vec::new(),
    });
    assert_eq!(
        classify(module.clone(), Some(true)),
        OwnerCatalog::Definite(CatalogAnswer::CompleteWithoutProvider)
    );
    assert_eq!(
        classify(module.clone(), None),
        OwnerCatalog::Definite(CatalogAnswer::Legacy)
    );
    module.state = Some(CatalogState::Stopped);
    module
        .capabilities
        .as_mut()
        .unwrap()
        .provides
        .push(LIMITS_KNOWN_CAPABILITY.into());
    assert_eq!(
        classify(module.clone(), Some(true)),
        OwnerCatalog::Definite(CatalogAnswer::LimitsKnown)
    );
    module.configured_enabled = Some(false);
    assert_eq!(
        classify(module, Some(true)),
        OwnerCatalog::Definite(CatalogAnswer::CompleteWithoutProvider)
    );
}

#[tokio::test(start_paused = true)]
async fn spend_outage_fonso_waits_even_when_the_last_word_is_none() {
    struct Strict {
        stack: Arc<Fake>,
        media: Mutex<Vec<VerdictRequest>>,
        card: AtomicBool,
    }
    #[async_trait]
    impl Owner for Strict {
        async fn verdict(
            &self,
            request: VerdictRequest,
            _: Option<&Hold>,
        ) -> Result<LimitVerdict<Verdict>, Unanswered> {
            decode_limits(
                self.stack
                    .call(VERDICT, serde_json::to_value(request).unwrap())
                    .await
                    .map(|body| {
                        CapabilityReply::Answer(
                            body,
                            crate::service::routing_transport::ResolvedProvider {
                                id: SPENDING_TRACKER.into(),
                                limits_known: true,
                            },
                        )
                    }),
            )
        }
        async fn media_verdict(
            &self,
            request: VerdictRequest,
            _: Option<&str>,
        ) -> Result<LimitVerdict<VerdictReply>, Unanswered> {
            let mut heard = self.media.lock().unwrap();
            heard.push(request);
            if self.card.load(Ordering::Relaxed) && heard.len() == 2 {
                decode_media_verdict(Ok(br#"{"result":{"decision":"ask","rule":{"scope":"workspace","id":"example-workspace","covers":"video","mode":"ask"},"card_id":"budget-72","approval":{"elicitation_id":"el_2843"}}}"#.to_vec())).map(LimitVerdict::legacy)
            } else {
                Err(Unanswered::Unavailable)
            }
        }
        async fn release(
            &self,
            _: &Hold,
            _: colliculus_core::budget::ReleaseUse,
        ) -> Result<ReleaseReply, Unanswered> {
            panic!("the request never got a hold")
        }
    }
    let owner = Arc::new(Strict {
        stack: Fake::new([none()]),
        card: AtomicBool::new(true),
        media: Mutex::default(),
    });
    let budget = Budget::new(owner.clone());
    budget.check(priced("remember-none")).await.unwrap();
    let request = VerdictRequest::new("fixture-order", cortexkit_role_budget::Kind::Media, 10)
        .with_agent_id("fixture-agent")
        .with_media(MediaSpend::new(
            MediaKind::Video,
            MediaUse::Alfonso,
            "fixture-provider",
            "fixture-model",
            "one video",
        ));
    let now = Instant::now();
    let verdict = budget.media_verdict(request.clone()).await.unwrap();
    assert_eq!(now.elapsed(), Duration::from_secs(1));
    assert_eq!(verdict.reply.approval.unwrap().elicitation_id, "el_2843");
    owner.card.store(false, Ordering::Relaxed);
    let now = Instant::now();
    assert_eq!(
        budget.media_verdict(request.clone()).await.unwrap_err(),
        Unanswered::TimedOut
    );
    assert_eq!(now.elapsed(), Duration::from_secs(60));
    assert!(owner
        .media
        .lock()
        .unwrap()
        .iter()
        .all(|sent| sent == &request));

    owner.stack.reply(set());
    budget.check(priced("remember-set")).await.unwrap();
    let now = Instant::now();
    assert_eq!(
        budget.media_verdict(request).await.unwrap_err(),
        Unanswered::TimedOut
    );
    assert_eq!(now.elapsed(), Duration::from_secs(60));
}
