use super::*;
use colliculus_core::catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue};
use colliculus_engines::engine::{legacy_descriptor, AuthDescriptor, AuthScheme, KeyDescriptor};
use colliculus_module::{peers::fake::VaultReply, vault::ScopedCredential};
use cortexkit_claustrum_client::ResolvedCredential;
use cortexkit_role_media::{
    describe::{Engine, Kind, LatencyClass},
    realtime::{RealtimePurpose, TokenRequest},
    streams::{StreamAnswer, StreamRequest},
};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn local_vendor(subject: &Harness, base: &str) {
    apply(
        &subject.fixtures.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
        &CatalogAnswer {
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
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
        let mut audio = Box::pin(handler.request_as("alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":0,"data":"AA=="}}"#));
        assert!(futures_util::poll!(&mut audio).is_pending());
        let response = handler
            .request_as(
                "alice",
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
        .configure_engines(
            [Kind::StreamTranscribe, Kind::Realtime]
                .into_iter()
                .map(|kind| {
                    Engine::new(
                        kind,
                        "openai".into(),
                        "gpt-live-transcribe".into(),
                        false,
                        vec!["audio/L16;rate=24000;channels=1".into()],
                        LatencyClass::Realtime,
                    )
                })
                .collect(),
        )
        .await
        .unwrap();
    subject
        .configure_principals(Principals::new(
            "reader",
            vec![cortexkit_role_media_conformance::subject::Agent::new(
                "agent", "alice",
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
    let http = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST")).and(wiremock::matchers::path("/realtime/client_secrets"))
        // https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"value":"invented-client-secret","expires_at":60,"session":{"id":"invented-mint-session"}})))
        .expect(1).mount(&http).await;
    local_vendor(&subject, &http.uri());
    let handler = subject.handler().await;
    let request = TokenRequest::new(
        "invented-call".into(),
        "agent".into(),
        RealtimePurpose::Dictation,
        "gpt-live-transcribe".into(),
        "invented-decision".into(),
    );
    let reply = handler
        .request_as(
            "alice",
            &serde_json::to_vec(&json!({"method":"realtime.token","params":request})).unwrap(),
        )
        .await;
    let HandlerOutcome::Response(bytes) = reply else {
        panic!("OpenAI mint must answer")
    };
    let token: cortexkit_role_media::realtime::TokenAnswer =
        cortexkit_role_media::wire::read_reply(&bytes).unwrap();
    assert_eq!(token.provider, "openai");
    let requests = http.received_requests().await.unwrap();
    let minted: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(
        minted["expires_after"],
        json!({"anchor":"created_at","seconds":60})
    );
    assert_eq!(
        minted["session"]["audio"]["input"]["transcription"]["model"],
        "gpt-live-transcribe"
    );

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
        while socket.next().await.is_some_and(|frame| frame.is_ok()) {}
    });
    let mut stream = handler
        .open_stream(
            "alice",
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
    let audio = handler.request_as("alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":0,"data":"AA=="}}"#).await;
    assert!(matches!(audio, HandlerOutcome::Response(_)));
    stream.events.recv().await.unwrap();
    let end = handler.request_as("alice", br#"{"method":"media.stream_audio","params":{"stream_id":"invented-stream","seq":1,"end":true}}"#).await;
    assert!(matches!(end, HandlerOutcome::Response(_)));
    assert!(matches!(
        (&mut stream.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    peer.await.unwrap();
    subject.shutdown().await.unwrap();
}
