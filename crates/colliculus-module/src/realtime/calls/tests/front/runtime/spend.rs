use super::*;
use crate::budget::tests::{error_frame, limit, sample, Fake};
use cortexkit_role_budget::Verdict;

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
async fn spend_limit_sample_voice_says_one_sentence_then_hangs_up_and_delivers_transcript() {
    let fake = Fake::new([Verdict::allow(), Verdict::Refuse { limit: limit() }]);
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
    let usage = f.f.row().usage;
    assert_eq!(usage.call_id.as_deref(), Some("invented-call"));
    assert_eq!(usage.failure.as_ref().unwrap().code, "spend_limit_reached");
    sample(
        "call-ended.json",
        json!({"frame":"stream_data","event":event,"usage":usage}),
    );
    f.f.calls.shutdown().await;
}
