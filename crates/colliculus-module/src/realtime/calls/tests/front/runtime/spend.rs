use super::*;
use crate::budget::tests::{
    assert_unpriced, contract_sample, error_frame, forget_price, limit, sample, Fake,
};
use cortexkit_role_budget::{Period, Scope, SpendLimit, Verdict};

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_call_key_refuses_before_routing_vault_and_mint() {
    let fake = Fake::new([Verdict::Refuse { limit: limit() }]);
    let f = FrontFixture::with_budget(None, "gpt-live-transcribe", fake.client());
    f.handler.recover().await.unwrap();
    let request = json!({"method":"realtime.token","params":f.request()});
    let error = error_frame(
        f.handler
            .request_as("reader", &serde_json::to_vec(&request).unwrap())
            .await,
    );
    assert_eq!(error["code"], "spend_limit_reached");
    assert_eq!(error["detail"]["limit"], json!(limit()));
    assert!(f.f.peers.admissions.lock().unwrap().is_empty());
    assert_eq!(f.f.peers.reads.load(Ordering::SeqCst), 0);
    assert!(f.adapter.sessions.lock().unwrap().is_empty());
    assert!(f.runner.calls().is_empty());
    assert!(
        fake.requests.lock().unwrap()[0].agent_id.is_none(),
        "the body target is not route attribution"
    );
    sample(
        "call-key-refused.json",
        json!({"request":request,"frame":"error","answer":error}),
    );
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_call_key_refusals() {
    for (name, withdrawn, reason) in [
        ("call-key-withdrawn.json", true, "catalog_withdrawn"),
        ("call-key-unchecked.json", false, "catalog_unchecked"),
    ] {
        let f = FrontFixture::with_budget(
            None,
            "gpt-live-transcribe",
            Fake::new([Verdict::allow()]).client(),
        );
        f.handler.recover().await.unwrap();
        if withdrawn {
            f.f.trust.withdraw();
        } else {
            f.f.trust
                .set_file(Err(std::io::ErrorKind::PermissionDenied));
        }
        let request = json!({"method":"realtime.token","params":f.request()});
        let error = error_frame(
            f.handler
                .request_as("reader", &serde_json::to_vec(&request).unwrap())
                .await,
        );
        assert_eq!(error["detail"]["reason"], reason);
        assert_eq!(f.f.peers.reads.load(Ordering::SeqCst), 0);
        crate::catalog::samples::sample(
            name,
            json!({"request":request,"frame":"error","answer":error}),
        );
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_limit_sample_voice_says_one_sentence_then_hangs_up_and_delivers_transcript() {
    let fake = Fake::new([
        Verdict::allow(),
        Verdict::Pending {
            limit: SpendLimit::new(
                Scope::Project,
                Period::Day,
                200_000_000,
                199_000_000,
                91_000,
            )
            .with_id("example-project"),
            card_id: "example-card".into(),
        },
    ]);
    let f = FrontFixture::with_budget(None, "gpt-live-transcribe", fake.client());
    f.runner
        .script("session.send", vec![handoffs::receipt("pending")]);
    let updates = f.attach_runtime().await;
    let mut watcher =
        f.f.calls
            .watch("reader", WatchRequest::new(f.request().call_id))
            .unwrap();
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "spoken-turn".into(),
            text: "Can we send the report?".into(),
        })
        .unwrap();
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    f.f.set(61_000);
    fake.wait_for_calls(2).await;
    until(|| !f.adapter.sender.events.lock().unwrap().is_empty()).await;
    {
        let events = f.adapter.sender.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(
            matches!(&events[0].1, ClientEvent::FinalSpeech { text } if text == "The spending limit was reached.")
        );
    }
    updates
        .send(CallUpdate::FinalSpeechCreated {
            response_id: "closing-response".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::FrontTranscript {
            item_id: "spoken-notice".into(),
            text: "The spending limit was reached.".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::ResponseDone {
            response_id: "closing-response".into(),
            usage: None,
        })
        .unwrap();
    turns().await;
    assert!(
        watcher.events.try_recv().is_err(),
        "hangup must allow the sentence to play"
    );
    updates
        .send(CallUpdate::FrontSpeechStopped {
            response_id: "closing-response".into(),
        })
        .unwrap();

    let event = tokio::time::timeout(Duration::from_secs(8), watcher.events.recv())
        .await
        .expect("call did not finish after final speech")
        .unwrap();
    assert_eq!(event.event_type, WatchType::Ended);
    let again =
        f.f.calls
            .watch("reader", WatchRequest::new(f.request().call_id))
            .unwrap()
            .initial;
    assert_eq!(again, event);
    let ended_answer = f.f.calls.ended("reader", f.f.end()).await.unwrap();
    assert_eq!(ended_answer.status, CallStatus::Ended);
    assert_eq!(ended_answer.failure, event.failure);
    let vector = contract_sample("realtime-spend-limit.json");
    let event_json = json!(event);
    let answer_json = json!(ended_answer);
    for (served, published) in [
        (event_json, &vector["ended_event"]),
        (answer_json, &vector["ended_answer"]),
    ] {
        assert_eq!(
            served.as_object().unwrap().keys().collect::<Vec<_>>(),
            published.as_object().unwrap().keys().collect::<Vec<_>>()
        );
        for field in ["code", "class", "retry_after_ms"] {
            assert_eq!(served["failure"][field], published["failure"][field]);
        }
        assert_eq!(served["failure"]["detail"]["resets_at_ms"], "91000");
        let mut detail = published["failure"]["detail"].clone();
        detail["resets_at_ms"] = json!("91000");
        assert_eq!(served["failure"]["detail"], detail);
    }
    until(|| {
        f.adapter.hangups.load(Ordering::SeqCst) == 1
            && f.runner
                .calls()
                .iter()
                .any(|call| call.method == "session.send")
    })
    .await;
    let sends = f.runner.calls();
    let transcript = sends
        .iter()
        .find(|call| call.method == "session.send")
        .unwrap()
        .params
        .to_string();
    assert!(transcript.contains("Can we send the report?"));
    assert!(transcript.contains("The spending limit was reached."));
    let requests = fake.requests.lock().unwrap().clone();
    assert_eq!(
        requests[0].request_id, requests[1].request_id,
        "a no-hold allow is checked fresh"
    );
    let mut usage = f.f.row().usage;
    assert_eq!(
        usage.budget_request_id.as_deref(),
        Some(requests[0].request_id.as_str())
    );
    assert_eq!(usage.call_id.as_deref(), Some("invented-call"));
    assert_eq!(usage.failure, event.failure);
    usage.budget_request_id = Some("colliculus-00000000-0000-4000-8000-000000000001".into());
    sample(
        "call-ended.json",
        json!({"frame":"stream_data","event":event,"ended_answer":ended_answer,"usage":usage}),
    );
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_a_withdrawal_ends_the_voice_without_a_word_and_delivers_the_transcript(
) {
    let fake = Fake::new([Verdict::allow()]);
    let f = FrontFixture::with_budget(None, "gpt-live-transcribe", fake.client());
    f.runner
        .script("session.send", vec![handoffs::receipt("pending")]);
    let updates = f.attach_runtime().await;
    let mut watcher =
        f.f.calls
            .watch("reader", WatchRequest::new(f.request().call_id))
            .unwrap();
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "spoken-turn".into(),
            text: "Can we send the report?".into(),
        })
        .unwrap();
    updates.send(CallUpdate::SpeechStarted).unwrap();
    turns().await;
    f.f.trust.withdraw();
    let event = watcher.events.recv().await.unwrap();
    assert_eq!(event.event_type, WatchType::Ended);
    let answer =
        f.f.calls
            .ended("reader", CallEndedRequest::new(f.request().call_id))
            .await
            .unwrap();
    assert_eq!(answer.failure, event.failure);
    crate::catalog::samples::sample(
        "openai-call-ended.json",
        json!({"frame":"stream_data","event":event,"ended_answer":answer}),
    );
    assert_eq!(
        event.failure.unwrap().detail.unwrap()["reason"],
        "catalog_withdrawn"
    );
    // The spoken goodbye of a spending limit would be one more paid turn.
    assert!(f.adapter.sender.events.lock().unwrap().is_empty());
    until(|| {
        f.adapter.hangups.load(Ordering::SeqCst) == 1
            && f.runner
                .calls()
                .iter()
                .any(|call| call.method == "session.send")
    })
    .await;
    assert!(f
        .runner
        .calls()
        .iter()
        .find(|call| call.method == "session.send")
        .unwrap()
        .params
        .to_string()
        .contains("Can we send the report?"));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_voice_call_asks_without_an_estimate_when_either_model_has_no_known_price() {
    for model in ["gpt-realtime-2.1", "gpt-live-transcribe"] {
        let fake = Fake::new([Verdict::allow()]).taking_unpriced();
        let f = FrontFixture::with_budget(None, "gpt-live-transcribe", fake.client());
        forget_price(&f.f.calls.inputs.store.lock().unwrap(), "openai", model);
        f.token("reader", f.request()).await.unwrap();
        assert_unpriced(&fake, 1);
        f.f.calls.shutdown().await;
    }
}
