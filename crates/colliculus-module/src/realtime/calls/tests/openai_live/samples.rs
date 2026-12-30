//! What an app and Astrocyte receive for a call at a spending limit or without
//! a trusted model catalog, served by a GPT-Live call, and the replies the agent's
//! orchestrator gets when it answers a request the call passed on.

use super::super::*;
use super::{
    delegation::{answer, commentary, delegation, heard, progressed, receipt, sent, watch},
    end::closes,
    token::{allow, request, LiveFixture, AGENT, CALL, HOLD, OFFER, PRINCIPAL, TTL},
};
use crate::budget::tests::{
    astro_sample, contract_sample, error_frame, fill_outage_allowance, limit, limits_none,
    limits_set, sample, Answer, Fake as BudgetFake,
};
use cortexkit_role_budget::{Period, Scope, SpendLimit, Verdict};

/// The served refusal of a key request, beside that request.
async fn refused_key(f: &LiveFixture, change: impl FnOnce()) -> Value {
    let handler = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL).await;
    change();
    let request = json!({"method":"realtime.token","params":request(Some(OFFER))});
    let error = error_frame(
        handler
            .request_as(PRINCIPAL, &serde_json::to_vec(&request).unwrap())
            .await,
    );
    json!({"request":request,"frame":"error","answer":error})
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_sample_call_key_times_out_before_routing_or_vendor_open() {
    let budget = BudgetFake::new(std::iter::repeat_with(|| Verdict::wait(5_000)).take(3));
    let f = LiveFixture::new(budget.clone());
    let started = tokio::time::Instant::now();
    let served = refused_key(&f, || {}).await;
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(served["answer"]["code"], "spending_unsettled");
    assert_eq!(served["answer"]["detail"]["retry_after_ms"], 5000);
    let asked = budget.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0], asked[1]);
    f.nothing_held();
    assert!(budget.releases.lock().unwrap().is_empty());
    sample("call-key-unsettled.json", served);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_call_start_and_key_retry_without_opening_at_the_vendor() {
    let budget = BudgetFake::new([
        Verdict::wait(250),
        Verdict::wait(250),
        allow(),
        Verdict::wait(250),
        Verdict::wait(250),
        allow(),
    ])
    .with_several_keys();
    let f = LiveFixture::new(budget.clone());
    let mut token = Box::pin(f.token(request(Some(OFFER))));
    for (count, key_known) in [(2, false), (5, true)] {
        tokio::select! {
            result = &mut token => panic!("expected a spending wait, got {result:?}"),
            _ = budget.wait_for_calls(count) => {},
        }
        assert_eq!(f.vendor.created(), 0);
        assert!(f.vault.calls().is_empty());
        assert_eq!(!f.routing.calls().is_empty(), key_known);
    }
    token.await.unwrap();
    let asked = budget.asked();
    assert_eq!(asked.len(), 6);
    assert!(asked[..3].iter().all(|question| question == &asked[0]));
    let mut keyed = asked[0].clone();
    keyed["credential_id"] = json!("fixture-credential");
    assert!(asked[3..].iter().all(|question| question == &keyed));
    assert_eq!(f.vendor.created(), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_call_key_keeps_the_earlier_admission_end_and_gives_it_back() {
    let budget = BudgetFake::new([allow(), Verdict::wait(5_000)]).with_several_keys();
    let f = LiveFixture::new(budget.clone());
    f.routing.set_admission_ttl_ms(3_000);
    let started = tokio::time::Instant::now();
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "spending_unsettled");
    assert_eq!(error.detail.retry_after_ms, Some(5000));
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    let asked = budget.asked();
    assert_eq!(asked.len(), 2);
    let mut keyed = asked[0].clone();
    keyed["credential_id"] = json!("fixture-credential");
    assert_eq!(asked[1], keyed);
    assert_eq!(*budget.releases.lock().unwrap(), [HOLD]);
    until(|| f.routes("run_finished") == 1).await;
    assert!(f.vault.calls().is_empty());
    assert_eq!(f.vendor.created(), 0);
    assert!(f.record().is_none());
    assert_eq!(f.lane.in_use(), 0);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_sample_call_ends_at_its_allowed_minute_with_usage_and_one_hold() {
    let budget = BudgetFake::new([allow(), Verdict::wait(5_000)])
        .with_limits()
        .stays_away();
    let f = LiveFixture::new(budget.clone());
    *f.vendor.close_usage.lock().unwrap() = Some(colliculus_engines::openai_live::LiveUsage {
        active_seconds: Some("18.75".into()),
        paused_seconds: Some("0".into()),
        seconds: Some("18.75".into()),
    });
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = watch(&f);
    f.advance(29_999);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(budget.asked().len(), 1);
    f.advance(1);
    budget.wait_for_calls(2).await;
    f.advance(5_000);
    budget.wait_for_calls(3).await;
    f.advance(24_999);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!f.record().unwrap().terminal);
    assert!(budget.releases.lock().unwrap().is_empty());
    f.advance(1);
    let ended = loop {
        let event = watch.events.recv().await.unwrap();
        if event.event_type == WatchType::Ended {
            break event;
        }
    };
    let failure = ended.failure.clone().unwrap();
    assert_eq!(failure.code, "spending_unsettled");
    assert_eq!(failure.retry_after_ms, Some(5000));
    let [usage] = <[_; 1]>::try_from(f.usage()).unwrap();
    assert_eq!(usage.measurements[0].quantity, "18.75");
    let asked = budget.asked();
    assert_eq!(
        asked[1]["request_id"],
        format!("{}:minute-1", asked[0]["request_id"].as_str().unwrap())
    );
    assert_eq!(asked[1]["hold_id"], HOLD);
    assert!(asked[1..].iter().all(|question| question == &asked[1]));
    let answer = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert_eq!(answer.failure, ended.failure);
    let event = crate::service::Handler::watch_answer(&watch, ended);
    assert_eq!(
        event.causes.as_ref().unwrap()[0]["code"],
        "spending_unsettled"
    );
    sample(
        "call-ended-unsettled.json",
        json!({"frame":"stream_data","event":event,"ended_answer":answer}),
    );
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn budget_hold_owner_change_ends_the_call_at_the_paid_minute_and_clears_the_duty() {
    let budget = BudgetFake::new([allow()]).with_limits();
    let f = LiveFixture::new(budget.clone());
    f.token(request(Some(OFFER))).await.unwrap();
    budget.replace_owner();
    f.calls.budget.catalog_changed().await;
    f.advance(30_000);
    tokio::time::sleep(Duration::from_millis(100)).await;
    f.advance(29_999);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let record = f.record().unwrap();
    assert!(!record.terminal);
    assert_eq!(closes(&f), 0);
    assert!(matches!(record.work, Work::OpenaiLive(binding) if binding.hold_id.is_some()));
    assert_eq!(budget.asked().len(), 1);

    f.advance(1);
    until(|| closes(&f) == 1).await;
    // The phone acknowledges the close before the call's end is committed.
    let ended = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert_eq!(ended.failure.unwrap().code, "spend_check_unavailable");
    until(|| matches!(f.record().unwrap().work, Work::OpenaiLive(binding) if binding.hold_id.is_none())).await;
    assert_eq!(budget.asked().len(), 1);
    assert!(budget.releases.lock().unwrap().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_call_renews_at_fifty_five_seconds_without_counting_a_minute_twice() {
    let budget = BudgetFake::new(
        std::iter::once(allow())
            .chain(std::iter::repeat_with(|| Verdict::wait(5_000)).take(5))
            .chain([allow(), allow()]),
    );
    let f = LiveFixture::new(budget.clone());
    f.token(request(Some(OFFER))).await.unwrap();
    f.advance(30_000);
    budget.wait_for_calls(2).await;
    for count in 3..=7 {
        f.advance(5_000);
        budget.wait_for_calls(count).await;
    }
    f.advance(5_000);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!f.record().unwrap().terminal);
    assert_eq!(budget.asked().len(), 7);
    f.advance(30_000);
    budget.wait_for_calls(8).await;
    let asked = budget.asked();
    assert!(asked[1..7].iter().all(|question| question == &asked[1]));
    assert_eq!(
        asked[7]["request_id"],
        format!("{}:minute-2", asked[0]["request_id"].as_str().unwrap())
    );
    assert_eq!(asked[7]["hold_id"], HOLD);
    let ended = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert!(ended.failure.is_none());
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_early_live_refusal_keeps_the_paid_minute_and_checks_again_at_its_end() {
    let limit = limit();
    for approved in [false, true] {
        let refusal = if approved {
            Verdict::Pending {
                limit: limit.clone(),
                card_id: "fixture-card".into(),
            }
        } else {
            Verdict::Refuse {
                limit: limit.clone(),
            }
        };
        let budget = BudgetFake::new([allow(), refusal]);
        let f = LiveFixture::new(budget.clone());
        f.token(request(Some(OFFER))).await.unwrap();
        let mut watch = watch(&f);
        f.advance(30_000);
        budget.wait_for_calls(2).await;
        f.advance(20_000);
        if approved {
            budget.reply(allow());
        } else {
            budget.reply(Answer::Slow);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(budget.asked().len(), 2);
        assert_eq!(closes(&f), 0);
        assert!(!f.record().unwrap().terminal);
        assert!(budget.releases.lock().unwrap().is_empty());
        f.advance(10_000);
        budget.wait_for_calls(3).await;
        let asked = budget.asked();
        assert_eq!(asked[1], asked[2]);
        if approved {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!f.record().unwrap().terminal);
            let ended = f
                .calls
                .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
                .await
                .unwrap();
            assert!(ended.failure.is_none());
        } else {
            // Acknowledge the close like the phone would, rather than waiting
            // out its separate deadline before the terminal event is committed.
            until(|| closes(&f) == 1).await;
            let ended = f
                .calls
                .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
                .await
                .unwrap();
            assert_eq!(ended.failure.as_ref().unwrap().code, "spend_limit_reached");
            let event = loop {
                let event = watch.events.recv().await.unwrap();
                if event.event_type == WatchType::Ended {
                    break event;
                }
            };
            assert_eq!(event.failure, ended.failure);
        }
        f.torn_down().await;
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_call_waits_for_the_restarted_owner_before_continuing_or_ending() {
    for recover in [true, false] {
        let budget = BudgetFake::new([
            allow().into(),
            Answer::Absent,
            Answer::Absent,
            Verdict::wait(5_000).into(),
            Verdict::wait(5_000).into(),
        ])
        .with_limits();
        let f = LiveFixture::new(budget.clone());
        f.routing.set_admission_ttl_ms(600_000);
        f.token(request(Some(OFFER))).await.unwrap();
        fill_outage_allowance(&f.calls.budget).await;
        f.advance(30_000);
        budget.wait_for_calls(3).await;
        f.advance(1_000);
        budget.wait_for_calls(4).await;
        f.advance(5_000);
        budget.wait_for_calls(5).await;
        budget.reply(if recover {
            allow()
        } else {
            Verdict::wait(5_000)
        });
        f.advance(5_000);
        budget.wait_for_calls(6).await;
        let asked = budget.asked();
        assert!(asked[2..].iter().all(|question| question == &asked[2]));
        assert_eq!(closes(&f), 0);

        if recover {
            // The grant at 41 s buys through 120 s, so the next check is at 90 s.
            f.advance(48_999);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(budget.asked().len(), 6);
            budget.reply(Verdict::wait(5_000));
            f.advance(1);
            budget.wait_for_calls(7).await;
            assert_ne!(budget.asked()[6]["request_id"], asked[2]["request_id"]);
            budget.reply(allow());
            f.advance(5_000);
            budget.wait_for_calls(8).await;
            assert_eq!(closes(&f), 0);
        } else {
            for count in 7..=9 {
                budget.reply(Verdict::wait(5_000));
                f.advance(5_000);
                budget.wait_for_calls(count).await;
            }
            f.advance(4_999);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(closes(&f), 0);
            f.advance(1);
            until(|| closes(&f) == 1).await;
        }
        let ended = f
            .calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap();
        assert_eq!(
            ended.failure.as_ref().map(|failure| failure.code.as_str()),
            (!recover).then_some("spending_unsettled")
        );
        f.torn_down().await;
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_outage_live_call_recovers_after_275_seconds_or_ends_at_300() {
    for recover in [true, false] {
        let budget = BudgetFake::new([allow()]).with_limits().stays_away();
        let f = LiveFixture::new(budget.clone());
        f.routing.set_admission_ttl_ms(600_000);
        f.token(request(Some(OFFER))).await.unwrap();
        fill_outage_allowance(&f.calls.budget).await;
        let started = f.calls.now();
        let tick = |elapsed| f.advance(started + elapsed - f.calls.now());
        let mut count = 2;
        for at in [30, 31, 33, 37, 45]
            .into_iter()
            .chain((60..=270).step_by(15))
        {
            tick(at * 1_000);
            count += 1;
            budget.wait_for_calls(count).await;
        }
        tick(275_000);
        assert_eq!(closes(&f), 0);
        if recover {
            budget.reply(allow());
        }
        tick(285_000);
        budget.wait_for_calls(count + 1).await;
        if !recover {
            tick(299_700);
            budget.wait_for_calls(count + 2).await;
        }
        let asked = budget.asked();
        assert_eq!(asked[2]["hold_id"], HOLD);
        assert!(asked[2..].iter().all(|question| question == &asked[2]));
        assert!(budget.releases.lock().unwrap().is_empty());
        tick(299_999);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(closes(&f), 0);
        tick(300_000);
        if recover {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(closes(&f), 0);
        } else {
            until(|| closes(&f) == 1).await;
        }
        let ended = f
            .calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap();
        assert_eq!(
            ended.failure.as_ref().map(|failure| failure.code.as_str()),
            (!recover).then_some("spend_check_unavailable")
        );
        f.torn_down().await;
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_a_twenty_second_call_asks_only_once() {
    let budget = BudgetFake::new([allow()]);
    let f = LiveFixture::new(budget.clone());
    f.token(request(Some(OFFER))).await.unwrap();
    f.advance(20_000);
    let ended = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert!(ended.failure.is_none());
    assert_eq!(budget.asked().len(), 1);
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_call_start_waits_ten_seconds_but_a_gone_caller_stops_waiting() {
    let budget = BudgetFake::new([Answer::Absent]).with_limits().stays_away();
    let f = LiveFixture::new(budget.clone());
    fill_outage_allowance(&f.calls.budget).await;
    let started = tokio::time::Instant::now();
    let served = refused_key(&f, || {}).await;
    assert_eq!(served["answer"]["code"], "spend_check_unavailable");
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    f.nothing_held();
    sample("call-key-not-checked.json", served);

    let count = budget.asked().len();
    let mut again = Box::pin(f.token(request(Some(OFFER))));
    tokio::select! {
        result = &mut again => panic!("expected a spending wait, got {result:?}"),
        _ = budget.wait_for_calls(count + 1) => {},
    }
    drop(again);
    budget.reply(allow());
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(budget.asked().len(), count + 1);
    assert!(f.record().is_none());
    f.nothing_held();
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_call_starts_at_once_when_the_owner_said_no_limits() {
    let budget = BudgetFake::new([limits_none()]).with_limits().stays_away();
    let mut f = LiveFixture::new(budget.clone());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media.sqlite");
    let check =
        colliculus_core::budget::Attribution::default().request("learn-none".into(), Some(1), None);
    budget
        .client()
        .with_limits_file(&path)
        .check(check)
        .await
        .unwrap();
    Arc::get_mut(&mut f.calls).unwrap().budget = budget.client().with_limits_file(&path);
    f.vendor.unchecked_start.store(true, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    f.token(request(Some(OFFER))).await.unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(budget.asked().len(), 2);
    assert!(f.record().is_some());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_outage_call_uses_allowance_after_one_unanswered_try() {
    use colliculus_core::budget::{Attribution, BOUND};

    let budget = BudgetFake::new([limits_set(), Answer::Slow])
        .with_limits()
        .stays_away();
    let f = LiveFixture::new(budget.clone());
    f.calls
        .budget
        .check(Attribution::default().request("remember-set".into(), Some(1), None))
        .await
        .unwrap();
    f.vendor.unchecked_start.store(true, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    f.token(request(Some(OFFER))).await.unwrap();
    assert_eq!(started.elapsed(), BOUND);
    assert_eq!(budget.asked().len(), 2);
    assert!(
        matches!(f.record().unwrap().work, Work::OpenaiLive(binding) if binding.hold_id.is_none())
    );
    assert!(budget.releases.lock().unwrap().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_call_ends_at_five_minutes_with_its_usage_and_one_hold() {
    let budget = BudgetFake::new([allow()]).with_limits().stays_away();
    let f = LiveFixture::new(budget.clone());
    *f.vendor.close_usage.lock().unwrap() = Some(colliculus_engines::openai_live::LiveUsage {
        active_seconds: Some("18.75".into()),
        paused_seconds: Some("0".into()),
        seconds: Some("18.75".into()),
    });
    f.token(request(Some(OFFER))).await.unwrap();
    fill_outage_allowance(&f.calls.budget).await;
    let mut watch = watch(&f);
    for (count, minute) in [(3, 1), (4, 2), (5, 3), (6, 4)] {
        f.advance(60_000);
        budget.wait_for_calls(count).await;
        assert!(!f.record().unwrap().terminal, "ended at minute {minute}");
        assert!(budget.releases.lock().unwrap().is_empty());
    }
    f.advance(60_000);
    let ended = loop {
        let event = watch.events.recv().await.unwrap();
        if event.event_type == WatchType::Ended {
            break event;
        }
    };
    let failure = ended.failure.clone().unwrap();
    assert_eq!(failure.code, "spend_check_unavailable");
    assert_eq!(failure.retry_after_ms, Some(5000));
    let [usage] = <[_; 1]>::try_from(f.usage()).unwrap();
    assert_eq!(usage.measurements[0].quantity, "18.75");
    assert!(budget.asked()[2..]
        .iter()
        .all(|request| request["hold_id"] == HOLD));
    let answer = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert_eq!(answer.failure, ended.failure);
    let event = crate::service::Handler::watch_answer(&watch, ended);
    sample(
        "call-ended-not-checked.json",
        json!({"frame":"stream_data","event":event,"ended_answer":answer}),
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_call_key_refuses_before_routing_vault_and_create() {
    let f = LiveFixture::new(BudgetFake::new([Verdict::Refuse { limit: limit() }]));
    let served = refused_key(&f, || {}).await;
    assert_eq!(served["answer"]["code"], "spend_limit_reached");
    assert_eq!(served["answer"]["detail"]["limit"], json!(limit()));
    assert!(f.runner.calls().is_empty());
    f.nothing_held();
    assert!(
        f.budget.requests.lock().unwrap()[0].agent_id.is_none(),
        "the body target is not route attribution"
    );
    sample("call-key-refused.json", served);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_call_key_refusals() {
    for (name, withdrawn, reason) in [
        ("call-key-withdrawn.json", true, "catalog_withdrawn"),
        ("call-key-unchecked.json", false, "catalog_unchecked"),
    ] {
        let f = LiveFixture::new(BudgetFake::new([allow()]));
        let served = refused_key(&f, || {
            if withdrawn {
                f.trust.withdraw();
            } else {
                f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
            }
        })
        .await;
        assert_eq!(served["answer"]["detail"]["reason"], reason);
        f.nothing_held();
        crate::catalog::samples::sample(name, served);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_a_call_ends_at_the_limit_with_its_usage() {
    const RESETS: u64 = 91_003;
    let limit = SpendLimit::new(
        Scope::Project,
        Period::Day,
        200_000_000,
        199_000_000,
        RESETS,
    )
    .with_id("example-project");
    let f = LiveFixture::new(BudgetFake::new([
        allow(),
        Verdict::Pending {
            limit,
            card_id: "example-card".into(),
        },
    ]));
    f.runner.script("session.send", vec![receipt("pending")]);
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = watch(&f);
    heard(&f, "Can we send the report?", 0, 400);
    f.advance(60_000);
    let event = loop {
        let event = watch.events.recv().await.unwrap();
        if event.event_type == WatchType::Ended {
            break event;
        }
    };
    let answer = f
        .calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert_eq!(answer.failure, event.failure);
    let published = contract_sample("realtime-spend-limit.json");
    let mut detail = published["ended_event"]["failure"]["detail"].clone();
    detail["resets_at_ms"] = json!(RESETS.to_string());
    // The published ending doesn't tell why it was refused yet.
    detail["reason"] = json!("limit_reached");
    for (served, published) in [
        (json!(event), &published["ended_event"]),
        (json!(answer), &published["ended_answer"]),
    ] {
        assert_eq!(
            served.as_object().unwrap().keys().collect::<Vec<_>>(),
            published.as_object().unwrap().keys().collect::<Vec<_>>()
        );
        for field in ["code", "class", "retry_after_ms"] {
            assert_eq!(served["failure"][field], published["failure"][field]);
        }
        assert_eq!(served["failure"]["detail"], detail);
    }
    let [mut usage] = <[_; 1]>::try_from(f.usage()).unwrap();
    let asked = f.budget.requests.lock().unwrap()[0].request_id.clone();
    assert_eq!(usage.budget_request_id, Some(asked));
    usage.budget_request_id = Some("colliculus-00000000-0000-4000-8000-000000000001".into());
    let event = crate::service::Handler::watch_answer(&watch, event);
    assert_eq!(
        event.causes.as_ref().unwrap()[0]["code"],
        "spending_approval_open"
    );
    assert_eq!(event.causes.as_ref().unwrap()[0]["started"], "yes");
    let bytes = serde_json::to_vec(&event).unwrap();
    let replay_bytes = |calls: &Calls| {
        let replay = calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();
        let [event] = replay.replay.as_slice() else {
            panic!("expected one replayed end")
        };
        serde_json::to_vec(&crate::service::Handler::watch_answer(
            &replay,
            event.clone(),
        ))
        .unwrap()
    };
    assert_eq!(replay_bytes(&f.calls), bytes);
    sample(
        "call-ended.json",
        json!({"frame":"stream_data","event":event,"ended_answer":answer,"usage":usage}),
    );
    f.torn_down().await;
    f.calls.shutdown().await;
    let inputs = &f.calls.inputs;
    let restarted = Arc::new(
        Calls::new(StreamInputs {
            store: inputs.store.clone(),
            clock: inputs.clock.clone(),
            routing: inputs.routing.clone(),
            vault: inputs.vault.clone(),
            catalog: inputs.catalog.clone(),
            declared: inputs.declared.clone(),
            rows: inputs.rows.clone(),
            config: inputs.config.clone(),
        })
        .unwrap(),
    );
    restarted.recover().await.unwrap();
    assert_eq!(replay_bytes(&restarted), bytes);
    restarted.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_astro_call_uses_its_initial_match_key_after_extension() {
    let f = LiveFixture::new(BudgetFake::new([allow(), allow()]));
    *f.vendor.close_usage.lock().unwrap() = Some(colliculus_engines::openai_live::LiveUsage {
        active_seconds: Some("18.75".into()),
        paused_seconds: Some("0".into()),
        seconds: Some("18.75".into()),
    });
    f.token(request(Some(OFFER))).await.unwrap();
    f.advance(60_000);
    f.budget.wait_for_calls(2).await;
    let ended = f
        .calls
        .ended(
            PRINCIPAL,
            CallEndedRequest::new(CALL.into()).with_video_ms(2_500),
        )
        .await
        .unwrap();
    assert!(ended.failure.is_none());
    f.torn_down().await;
    let requests = f.budget.requests.lock().unwrap().clone();
    // A minute of audio and of camera time at the fixture's prices.
    assert_eq!(requests[0].est_cost_nanos, 70_000_080);
    assert_eq!(requests[1].est_cost_nanos, 70_000_080);
    assert_eq!(
        requests[1].request_id,
        format!("{}:minute-1", requests[0].request_id)
    );
    assert_eq!(requests[1].hold_id.as_deref(), Some(HOLD));
    let [usage] = <[_; 1]>::try_from(f.usage()).unwrap();
    {
        let wire = f.budget.wire.lock().unwrap();
        assert_eq!(wire.len(), 3);
        astro_sample("call", &wire, &requests[0].request_id, 104, Some(usage));
    }
    f.calls.shutdown().await;
}

const ORCHESTRATOR: &str = "invented-orchestrator";

/// One of Prefrontal's recorded `voice_front.reply` exchanges, whose set's
/// checksums still hold.
fn prefrontal(set: &str, name: &str) -> Value {
    use sha2::{Digest, Sha256};
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join(set);
    for pin in std::fs::read_to_string(directory.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (checksum, file) = pin.split_once("  ").unwrap();
        let bytes = std::fs::read(directory.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), checksum, "{file}");
    }
    let path = directory.join(format!("voice-reply-{name}.json"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// The recorded request, addressed to the request this call passed on.
fn addressed(sample: &Value) -> Value {
    let mut request = sample["request"].clone();
    let params = request["params"].as_object_mut().unwrap();
    params.insert("agent_id".into(), json!(AGENT));
    params.insert("session".into(), json!("invented-head"));
    params.insert(
        "send_id".into(),
        json!(cortexkit_role_media::handoff::hand_off_send_id(
            CALL, PRINCIPAL, 1
        )),
    );
    request
}

/// A call that passed one request on, and the handler its orchestrator answers.
async fn passed_on() -> (LiveFixture, crate::service::Handler) {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let handler = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL)
        .await
        .with_test_orchestrator(ORCHESTRATOR);
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script("session.send", vec![receipt("pending")]);
    f.token(request(Some(OFFER))).await.unwrap();
    heard(&f, "please check the build", 0, 1_000);
    delegation(&f, "item_h", 1_000);
    until(|| sent(&f).len() == 1).await;
    (f, handler)
}

async fn replies(handler: &crate::service::Handler, request: &Value, sample: &Value) {
    let outcome = handler
        .request_as(
            &format!("reserved:{ORCHESTRATOR}"),
            &serde_json::to_vec(request).unwrap(),
        )
        .await;
    let subc_client_rs::HandlerOutcome::Response(bytes) = outcome else {
        panic!("expected a unary voice reply outcome");
    };
    assert_eq!(bytes, serde_json::to_vec(&sample["reply"]).unwrap());
}

#[tokio::test(start_paused = true)]
async fn prefrontal_samples_replay_exact_handler_replies() {
    const SET: &str = "prefrontal-voice-handoff-v1";
    let (f, handler) = passed_on().await;
    let [no_call, accepted, duplicate] =
        ["no-call", "accepted", "duplicate"].map(|name| prefrontal(SET, name));
    replies(&handler, &no_call["request"], &no_call).await;
    let request = addressed(&accepted);
    for principal in ["reserved:impostor", "unverified", "direct"] {
        assert!(matches!(
            handler
                .request_as(principal, &serde_json::to_vec(&request).unwrap())
                .await,
            subc_client_rs::HandlerOutcome::ErrorWithDetail { code, .. } if code == "not_allowed"
        ));
    }
    replies(&handler, &request, &accepted).await;
    // The same reply sent again gets the recorded duplicate answer.
    replies(&handler, &request, &duplicate).await;
    until(|| sent(&f).len() == 2).await;
    let text = request["params"]["text"].as_str().unwrap();
    // The recorded answer has something to look at.
    let rest = "The rest of the answer is in the chat; say so briefly.";
    assert_eq!(
        sent(&f)[1],
        commentary("item_h", &format!("{text}\n{rest}"))
    );
    f.calls.shutdown().await;
}

/// A progress note (`key`, no `done`) is spoken and leaves the request open; the
/// keyed final (`done: true`) is spoken as the answer.
#[tokio::test(start_paused = true)]
async fn prefrontal_keyed_samples_speak_progress_then_answer() {
    let (f, handler) = passed_on().await;
    let mut spoken = Vec::new();
    for (name, progress) in [("keyed-progress", true), ("keyed-done", false)] {
        let sample = prefrontal("prefrontal-voice-handoff-v1.1", name);
        let request = addressed(&sample);
        replies(&handler, &request, &sample).await;
        let text = request["params"]["text"].as_str().unwrap();
        spoken.push(if progress {
            commentary("item_h", &progressed(text))
        } else {
            commentary("item_h", text)
        });
        until(|| sent(&f).len() == 1 + spoken.len()).await;
    }
    assert_eq!(sent(&f)[1..], spoken);
    f.calls.shutdown().await;
}
