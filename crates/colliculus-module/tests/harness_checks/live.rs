use super::*;
use colliculus_core::catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue};
use colliculus_engines::engine::{legacy_descriptor, AuthDescriptor, AuthScheme, KeyDescriptor};
use colliculus_module::{peers::fake::VaultReply, vault::ScopedCredential};
use cortexkit_claustrum_client::ResolvedCredential;
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    streams::{StreamAnswer, StreamRequest},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use subc_client_rs::HandlerOutcome;
use tokio_tungstenite::tungstenite::Message;

use crate::harness::real;

#[tokio::test]
async fn registered_modules_with_the_same_stream_id_admit_and_finish_separately() {
    use cortexkit_role_media_conformance::subject::{Request, Script, ScriptStep};
    use sha2::{Digest, Sha256};
    use std::time::Duration;

    const FORMAT: &str = "audio/L16;rate=16000;channels=1";
    let subject = Harness::new().await.unwrap();
    let routing = RecordingRoutingPeer::new();
    subject
        .configure_peers(routing.clone(), RecordingVendor::new())
        .await
        .unwrap();
    subject
        .configure_engines(vec![Engine::new(
            Kind::StreamTranscribe,
            "fixture".into(),
            "stream".into(),
            false,
            vec![FORMAT.into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    let principals = ["reserved:alice", "reserved:bob"];
    for principal in principals {
        subject
            .script_engine(
                "stream",
                Script::new(vec![
                    ScriptStep::Pause,
                    ScriptStep::Final(json!({"segment":0,"text":"words","words":[]})),
                ]),
            )
            .await
            .unwrap();
        subject.open_stream(principal, json!({
            "stream_id":"shared", "model":"stream", "decision_id":"decision", "format":FORMAT,
        })).await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        for principal in principals {
            for frame in [
                json!({"stream_id":"shared", "seq":0, "data":"AAA="}),
                json!({"stream_id":"shared", "seq":1, "end":true}),
            ] {
                subject
                    .call_as(principal, Request::new("media.stream_audio", frame))
                    .await
                    .unwrap();
            }
            loop {
                let observed = subject.poll_stream(principal, "shared").await.unwrap();
                if let Some(answer) = observed.answer {
                    assert_eq!(answer["result"]["segments"][0]["text"], "words");
                    break;
                }
                assert!(!observed.closed, "stream closed without an answer");
            }
        }
        subject.advance_clock(2_000).await.unwrap();
    })
    .await
    .expect("both streams should finish");

    let trace = routing.calls();
    let admits: Vec<_> = trace
        .iter()
        .filter(|(method, req)| method == "route.account_for" && req["mode"] != "renew")
        .map(|(_, req)| req)
        .collect();
    assert_eq!(admits.len(), 2);
    assert_ne!(admits[0]["admission_id"], admits[1]["admission_id"]);
    for (principal, admit) in principals.into_iter().zip(admits) {
        let canonical = format!(r#"{{"principal":"{principal}","stream_id":"shared"}}"#);
        let key = format!("stream:{:x}", Sha256::digest(canonical.as_bytes()));
        assert_eq!(admit["conversation_key"], key);
        let id = admit["admission_id"].as_str().unwrap();
        for (kind, suffix) in [
            ("admission_started", "started"),
            ("run_finished", "finished"),
        ] {
            let observations: Vec<_> = trace
                .iter()
                .filter(|(method, req)| {
                    method == "route.account_observe"
                        && req["kind"] == kind
                        && req["admission_id"] == id
                })
                .collect();
            assert_eq!(observations.len(), 1, "{principal}: {kind}");
            assert_eq!(observations[0].1["event_id"], format!("{id}/{suffix}"));
        }
    }
    subject.shutdown().await.unwrap();
}

fn local_vendor(subject: &Harness, base: &str) {
    apply(
        &subject.fixtures.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
        &CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some(base.into()),
                price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
            }),
        },
    )
    .unwrap();
    subject.fixtures.vault.script(
        "fixture-credential",
        vec![VaultReply::Described(ScopedCredential {
            credential: ResolvedCredential::new(b"invented-fixture".to_vec(), "1".into(), None),
            descriptor: KeyDescriptor {
                hosts: Some(vec!["127.0.0.1".into()]),
                auth: Some(AuthDescriptor {
                    header: "Authorization".into(),
                    scheme: AuthScheme::Bearer,
                }),
                invalid_key: legacy_descriptor("openai").unwrap().invalid_key,
            },
        })],
    );
}

#[tokio::test(start_paused = true)]
async fn malformed_open_closes_held_audio_before_grace_expires() {
    let subject = Harness::new().await.unwrap();
    subject
        .configure_engines(vec![Engine::new(
            Kind::StreamTranscribe,
            "openai".into(),
            "stream".into(),
            false,
            vec!["audio/L16;rate=24000;channels=1".into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    let handler = subject.handler().await;
    for params in [
        json!({"stream_id":"invented-stream"}),
        json!({"stream_id":"invented-stream","model":false,"format":"audio/L16"}),
        json!({"stream_id":"invented-stream","model":"stream","format":"audio/L16","extra":true}),
    ] {
        let mut audio = Box::pin(handler.request_as("reserved:alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":0,"data":"AA=="}}"#));
        assert!(futures_util::poll!(&mut audio).is_pending());
        let response = handler
            .request_as(
                "reserved:alice",
                &serde_json::to_vec(&json!({"method":"media.stream_transcribe","params":params}))
                    .unwrap(),
            )
            .await;
        assert!(
            matches!(response, HandlerOutcome::ErrorWithDetail { code, .. } if code == "invalid_params")
        );
        let std::task::Poll::Ready(response) = futures_util::poll!(&mut audio) else {
            panic!("refused open left audio waiting for grace expiry");
        };
        assert!(
            matches!(response, HandlerOutcome::ErrorWithDetail { code, .. } if code == "stream_closed")
        );
    }
    subject.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_assembly_without_vendor_injection_uses_openai() {
    let subject = Harness::with_factory(Arc::new(|fixtures| {
        real::services_with_injection(fixtures, false)
    }))
    .await
    .unwrap();
    subject
        .configure_engines(vec![Engine::new(
            Kind::StreamTranscribe,
            "openai".into(),
            "gpt-live-transcribe".into(),
            false,
            vec!["audio/L16;rate=24000;channels=1".into()],
            LatencyClass::Realtime,
        )])
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "reader",
            vec![cortexkit_role_media_conformance::subject::Agent::new(
                "agent",
                "reserved:alice",
            )],
        ))
        .await
        .unwrap();
    let routing = RecordingRoutingPeer::new();
    routing.set_admission_ttl_ms(60_000);
    subject
        .configure_peers(routing, RecordingVendor::new())
        .await
        .unwrap();
    let handler = subject.handler().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    local_vendor(
        &subject,
        &format!("http://{}/v1", listener.local_addr().unwrap()),
    );
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap().into_text().unwrap(),
            colliculus_engines::openai::stream::SETUP
        );
        // https://developers.openai.com/api/reference/resources/realtime/server-events
        socket
            .send(Message::text(
                json!({"type":"session.updated","session":{"id":"invented-stream-session"}})
                    .to_string(),
            ))
            .await
            .unwrap();
        let append: Value =
            serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                .unwrap();
        assert_eq!(append["type"], "input_audio_buffer.append");
        for frame in [
            json!({"type":"input_audio_buffer.committed","item_id":"invented-item"}),
            json!({"type":"conversation.item.input_audio_transcription.completed","item_id":"invented-item","content_index":0,"transcript":"Words.","usage":{"type":"duration","seconds":0.1}}),
        ] {
            socket.send(Message::text(frame.to_string())).await.unwrap();
        }
        // The end of the input is a commit, which this server has no audio for.
        while let Some(Ok(frame)) = socket.next().await {
            if matches!(&frame, Message::Text(text) if text.contains("input_audio_buffer.commit")) {
                let empty = json!({"type":"error","error":{"type":"invalid_request_error","message":"empty"}});
                socket.send(Message::text(empty.to_string())).await.unwrap();
            }
        }
    });
    let mut stream = handler
        .open_stream(
            "reserved:alice",
            None,
            StreamRequest::new(
                "invented-stream".into(),
                "gpt-live-transcribe".into(),
                "audio/L16;rate=24000;channels=1".into(),
            )
            .with_decision_id("invented-decision".into()),
        )
        .unwrap();
    (&mut stream.accepted).await.unwrap().unwrap();
    let audio = handler.request_as("reserved:alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":0,"data":"AA=="}}"#).await;
    assert!(matches!(audio, HandlerOutcome::Response(_)));
    stream.events.recv().await.unwrap();
    let end = handler.request_as("reserved:alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":1,"end":true}}"#).await;
    assert!(matches!(end, HandlerOutcome::Response(_)));
    assert!(matches!(
        (&mut stream.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    peer.await.unwrap();
    subject.shutdown().await.unwrap();
}
