use super::*;
use crate::peers::{
    fake::CallDeliveryFake,
    voice_call_delivery::{Route, METHOD},
};

fn ready() -> Route {
    Route::Coordinate("example-coordination".into())
}

fn accepted(duplicate: bool) -> RunnerReply {
    RunnerReply::Answer(json!({"accepted": true, "duplicate": duplicate}))
}

async fn with_delivery(
    route: Route,
    replies: Vec<RunnerReply>,
) -> (LiveFixture, Arc<CallDeliveryFake>) {
    let delivery = Arc::new(CallDeliveryFake::new(route));
    delivery.wire.script(METHOD, replies);
    let fixture = LiveFixture::new(BudgetFake::new([allow()])).with_call_delivery(delivery.clone());
    (join(fixture).await, delivery)
}

async fn advance(f: &LiveFixture, ms: u64) {
    f.advance(ms);
    tokio::time::advance(Duration::from_millis(ms)).await;
    later(f, 0).await;
}

async fn hang_up(f: &LiveFixture) {
    heard(f, SAID, 1_000, 1_400);
    spawn_end(f, None).await.unwrap();
    until(|| {
        let record = f.record().unwrap();
        !live(&record).lease_end_pending
            && live(&record).hold_id.is_none()
            && record.admission_released
            && record.forks.is_empty()
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn coordinated_handover_keeps_the_request_identical_after_a_lost_answer_and_restart() {
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let lost = RunnerReply::Held {
        entered: entered.clone(),
        release,
        reply: Box::new(accepted(false)),
    };
    let (f, delivery) = with_delivery(ready(), vec![lost, accepted(true)]).await;
    heard(&f, SAID, 1_000, 1_400);
    spawn_end(&f, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    until(|| leases(&f).len() == 2).await;
    assert!(
        keeps_words(&f),
        "ending the lease did not wait for the receipt"
    );
    let first = &delivery.wire.calls()[0].params;
    let record = f.record().unwrap();
    let send_id = &end_ids(1)[0];
    let card_id = send_id.replace("-end", "-card");
    assert_eq!(&cards(&f)[0].0, &card_id);
    assert_eq!(cards(&f)[0].1["passed_on"], json!([]));
    assert_eq!(
        first,
        &json!({
            "agent_id": AGENT, "call_id": CALL, "said_at_ms": record.usage.finished_at_ms,
            "send_id": send_id, "text": record.end_message.as_ref().unwrap().text,
            "notice_record": {"writer": "colliculus", "id": card_id},
        })
    );

    assert!(matches!(&record.end_message.unwrap().delivery,
        colliculus_core::realtime::EndDelivery::Coordinated(state) if state.attempts == 1));
    delivery.set_route(Route::Direct);
    restarted(&f).await;
    assert_eq!(delivery.wire.calls().len(), 1);
    advance(&f, 4_999).await;
    assert_eq!(delivery.wire.calls().len(), 1);
    assert!(messages(&f).is_empty());
    delivery.set_route(ready());
    advance(&f, 1).await;
    assert_eq!(&delivery.wire.calls()[1].params, first);
    assert_eq!(cards(&f).len(), 1);
    assert!(messages(&f).is_empty());
    assert_eq!(asked(&f), 0);
    finished(&f);
    advance(&f, DAY).await;
    assert_eq!(delivery.wire.calls().len(), 2);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_stopped_peer_can_take_the_call_after_the_lease_ends() {
    let (f, delivery) = with_delivery(Route::Wait, vec![accepted(false)]).await;
    f.display
        .script("display.write", vec![RunnerReply::Unavailable]);
    hang_up(&f).await;
    assert!(keeps_words(&f));
    assert_eq!(leases(&f).len(), 2);
    assert!(delivery.wire.calls().is_empty());
    delivery.set_route(ready());
    advance(&f, 5_000).await;
    let calls = delivery.wire.calls();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].params.get("notice_record").is_none());
    assert_eq!(cards(&f).len(), 1);
    assert!(messages(&f).is_empty());
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn an_old_peer_commits_the_call_to_legacy_delivery_even_if_it_upgrades() {
    let (f, delivery) = with_delivery(Route::Direct, vec![accepted(false)]).await;
    hung_up(&f, vec![RunnerReply::Unavailable]).await;
    under_way(&f);
    assert_eq!(cards(&f)[0].0, end_ids(1)[0]);
    delivery.set_route(ready());
    f.runner
        .script("session.send_status", vec![receipt("active")]);
    restarted(&f).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 1));
    assert!(delivery.wire.calls().is_empty());
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn every_final_handover_refusal_purges_the_text_without_a_retry() {
    for code in [
        "voice_call_unknown",
        "voice_call_over",
        "voice_call_conflict",
        "agent_gone",
        "not_permitted",
        "request_invalid",
    ] {
        let refused = RunnerReply::Refused(json!({"code": code}));
        let (f, delivery) = with_delivery(ready(), vec![refused]).await;
        hang_up(&f).await;
        finished(&f);
        advance(&f, 60_000).await;
        assert_eq!(delivery.wire.calls().len(), 1, "{code}");
        assert!(messages(&f).is_empty());
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_handover_is_deleted_at_twenty_four_hours_even_after_restart() {
    let (f, delivery) = with_delivery(ready(), vec![RunnerReply::Unavailable]).await;
    hang_up(&f).await;
    assert!(keeps_words(&f));
    f.calls.shutdown().await;
    f.advance(DAY);
    f.calls.recover().await.unwrap();
    later(&f, 0).await;
    assert_eq!(delivery.wire.calls().len(), 1);
    assert!(messages(&f).is_empty());
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_voice_says_when_the_request_will_reach_the_fonso_in_the_call_notes() {
    for route in [Route::Direct, Route::Wait, ready()] {
        let deferred = matches!(route, Route::Coordinate(_));
        let (f, _) = with_delivery(route, vec![]).await;
        f.runner
            .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
        f.runner.script(
            "session.send",
            vec![RunnerReply::Answer(json!({
                "state": "not_delivered", "reason": "routing_refused"
            }))],
        );
        heard(&f, "please restart the build", 0, 1_000);
        delegation(&f, "item_h", 1_000);
        let words = if deferred {
            "That request didn't reach Aster yet. It's in the notes of this call, which Aster gets as soon as it can work again."
        } else {
            "That request didn't reach Aster, because its account has no room right now. Please ask again later."
        };
        until(|| sent(&f).contains(&commentary("item_h", words))).await;
        f.calls.shutdown().await;
    }
}
