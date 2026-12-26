use std::{future::Future, time::Duration};

use cortexkit_role_media::{
    streams::{Segment, StreamEvent},
    usage::{Measure, MeasurementRole as Role, Source, Unit},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
    WebSocketStream,
};

use super::super::OpenAi;
use crate::{
    engine::{
        legacy_descriptor,
        stream::{
            StreamEngine, StreamEngineReport, StreamEngineRequest, StreamSession, StreamUpdate,
        },
        ClassifiedOutcome, EngineCredential, EngineFailure, InvalidKeyRule,
    },
    rows,
};

type Peer = WebSocketStream<TcpStream>;
const BOUND: Duration = Duration::from_secs(2);

// Setup and all client frames follow VENDOR.md's references:
// https://developers.openai.com/api/docs/guides/realtime-websocket
// https://developers.openai.com/api/reference/resources/realtime/client-events#session.update
// https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.append
// https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.commit
const EXPECTED_SETUP: &str = r#"{"type":"session.update","session":{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}}}"#;

async fn fixture<F, Fut>(script: F) -> (StreamEngineRequest, JoinHandle<()>)
where
    F: FnOnce(Peer) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut peer = accept_hdr_async(tcp, check_upgrade).await.unwrap();
        let setup = peer.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(setup.as_str(), EXPECTED_SETUP);
        script(peer).await;
    });
    (
        StreamEngineRequest {
            base_url: format!("http://{address}/catalog/v1/"),
            credential: EngineCredential::new(
                b"invented-fixture".to_vec(),
                legacy_descriptor("openai").unwrap().auth.unwrap(),
                InvalidKeyRule::Legacy,
            ),
        },
        task,
    )
}

// The WebSocket callback requires an owned HTTP response as its error type.
#[allow(clippy::result_large_err)]
fn check_upgrade(
    request: &Request,
    response: Response,
) -> Result<Response, tokio_tungstenite::tungstenite::handshake::server::ErrorResponse> {
    assert_eq!(
        request.uri().to_string(),
        "/catalog/v1/realtime?model=gpt-realtime-2.1"
    );
    // Keep authentication bytes out of assertion diagnostics.
    assert!(request
        .headers()
        .get("authorization")
        .is_some_and(|value| value.as_bytes() == b"Bearer invented-fixture"));
    Ok(response)
}

async fn send(peer: &mut Peer, frame: Value) {
    peer.send(Message::text(frame.to_string())).await.unwrap();
}

async fn client_frame(peer: &mut Peer) -> Value {
    serde_json::from_str(&peer.next().await.unwrap().unwrap().into_text().unwrap()).unwrap()
}

// https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated
async fn ready(peer: &mut Peer) {
    send(peer, json!({"type":"session.updated","event_id":"event_fixture_ready","session":{"id":"sess_fixture","type":"realtime","model":"gpt-realtime-2.1"}})).await;
}

// https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed
async fn committed(peer: &mut Peer, id: &str, previous: Option<&str>) {
    send(peer, json!({"type":"input_audio_buffer.committed","event_id":format!("event_{id}"),"item_id":id,"previous_item_id":previous})).await;
}

// https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.delta
async fn delta(peer: &mut Peer, id: &str, text: &str) {
    send(peer, json!({"type":"conversation.item.input_audio_transcription.delta","event_id":format!("event_delta_{id}"),"item_id":id,"content_index":0,"delta":text})).await;
}

// https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
// The transcription-only session billed only transcription duration, not the realtime model:
// recorded supplied ruling 3, live test 2026-11-13.
async fn completed(peer: &mut Peer, id: &str, text: &str, usage: Value) {
    send(peer, json!({"type":"conversation.item.input_audio_transcription.completed","event_id":format!("event_done_{id}"),"item_id":id,"content_index":0,"transcript":text,"usage":usage})).await;
}

// https://developers.openai.com/api/reference/resources/realtime/server-events#error
async fn error(peer: &mut Peer, code: Option<&str>) {
    send(peer, json!({"type":"error","event_id":"event_fixture_error","error":{"type":"invalid_request_error","code":code,"message":"private vendor detail"}})).await;
}

// The nested event id names the client event that caused the error.
async fn error_for(peer: &mut Peer, client_event: &str) {
    send(peer, json!({"type":"error","event_id":"event_fixture_error","error":{"type":"invalid_request_error","code":"fixture_refused","message":"private vendor detail","event_id":client_event}})).await;
}

fn commit() -> Value {
    json!({"type":"input_audio_buffer.commit","event_id":"end_of_input"})
}

/// Takes a commit and answers it as the provider does when no audio is left. The
/// reference documents that error without its code or message.
async fn nothing_left(peer: &mut Peer) {
    assert_eq!(client_frame(peer).await, commit());
    error(peer, None).await;
}

/// Lets the client's time limit pass once it has got this far. A short real limit
/// could already end the connection, and the peer would wait for it forever.
async fn time_limit_passes() {
    tokio::time::pause();
    tokio::time::advance(BOUND).await;
}

async fn no_more_audio(mut peer: Peer) {
    match peer.next().await {
        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {}
        _ => panic!("unexpected client frame after input ended"),
    }
}

async fn open(request: StreamEngineRequest) -> Box<dyn StreamSession> {
    OpenAi::new()
        .with_timeout(BOUND)
        .open(request)
        .await
        .unwrap()
}

async fn event(session: &mut dyn StreamSession) -> StreamEvent {
    loop {
        match session.next_update().await.unwrap() {
            StreamUpdate::Event(event) => return event,
            StreamUpdate::Usage(_) => {}
            StreamUpdate::Finished(report) => panic!("unexpected terminal report: {report:?}"),
        }
    }
}

async fn finish(session: &mut dyn StreamSession) -> StreamEngineReport {
    loop {
        if let StreamUpdate::Finished(report) = session.next_update().await.unwrap() {
            assert!(session.next_update().await.is_none());
            return report;
        }
    }
}

fn assert_failure(report: &StreamEngineReport, expected: ClassifiedOutcome, code: Option<&str>) {
    let Some(EngineFailure::Classified {
        outcome,
        provider_code,
        message,
        ..
    }) = &report.failure
    else {
        panic!("expected classified failure");
    };
    assert_eq!(*outcome, expected);
    assert_eq!(provider_code.as_deref(), code);
    assert!(!message.contains("private vendor detail"));
}

#[test]
fn catalog_url_and_adapter_are_stream_specific() {
    assert_eq!(
        super::websocket_url(rows::seed_wire_api("openai").unwrap()).unwrap(),
        "wss://api.openai.com/v1/realtime?model=gpt-realtime-2.1"
    );
    assert_eq!(
        super::websocket_url("http://localhost:3141/prefix/v1/").unwrap(),
        "ws://localhost:3141/prefix/v1/realtime?model=gpt-realtime-2.1"
    );
    for base in [
        "https://user:pass@example.invalid/v1",
        "https://example.invalid/v1?key=invalid",
        "http://example.invalid/v1",
        "ws://localhost:3141/v1",
        "file:///v1",
    ] {
        assert!(super::websocket_url(base).is_err());
    }
    for row in rows::compiled_rows().unwrap() {
        assert_eq!(
            row.stream_adapter(BOUND).is_some(),
            row.engine.kind.as_str() == "stream_transcribe"
        );
    }
}

#[tokio::test]
async fn vad_partials_replace_and_ordered_finals_bill_distinct_items_before_end() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        assert_eq!(
            client_frame(&mut peer).await,
            json!({"type":"input_audio_buffer.append","event_id":"audio","audio":"AQID"})
        );
        committed(&mut peer, "item_first", None).await;
        delta(&mut peer, "item_first", "Hel").await;
        delta(&mut peer, "item_first", "lo").await;
        committed(&mut peer, "item_second", Some("item_first")).await;
        delta(&mut peer, "item_second", "Later").await;
        completed(
            &mut peer,
            "item_second",
            "Later.",
            json!({"type":"duration","seconds":2.5}),
        )
        .await;
        // A repeated completion is not a second bill or final segment.
        completed(
            &mut peer,
            "item_second",
            "Later.",
            json!({"type":"duration","seconds":2.5}),
        )
        .await;
        completed(
            &mut peer,
            "item_first",
            "Hello.",
            json!({"type":"duration","seconds":1.25}),
        )
        .await;
        nothing_left(&mut peer).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1, 2, 3]).await.unwrap();
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::partial(0, "Hel".into())
    );
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::partial(0, "Hello".into())
    );
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::Final {
            segment: 0,
            text: "Hello.".into(),
            words: vec![]
        }
    );
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::Final {
            segment: 1,
            text: "Later.".into(),
            words: vec![]
        }
    );
    // Both finals reached the caller while input was still open.
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert!(report.failure.is_none());
    assert_eq!(
        report.segments,
        vec![
            Segment::new(0, "Hello.".into(), vec![]),
            Segment::new(1, "Later.".into(), vec![])
        ]
    );
    assert_eq!(report.measurements.len(), 1);
    let billed = &report.measurements[0];
    assert_eq!(
        (
            &billed.role,
            &billed.unit,
            billed.quantity.as_str(),
            billed.measure,
            billed.source
        ),
        (
            &Role::InputAudio,
            &Unit::Second,
            "3.75",
            Measure::Billed,
            Source::VendorReply
        )
    );
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn end_without_audio_never_commits_and_empty_result_has_no_measurements() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[]).await.unwrap();
    session.end_input().await.unwrap();
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::EmptyResult, None);
    assert!(report.segments.is_empty());
    assert!(report.measurements.is_empty());
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn a_vad_commit_that_crosses_the_end_is_followed_by_another_and_updates_stay_ordered() {
    use tokio_tungstenite::{
        tungstenite::protocol::{
            frame::{
                coding::{Data, OpCode},
                Frame,
            },
            Role as SocketRole,
        },
        MaybeTlsStream,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let tcp = cortexkit_tls::proxy::connect("ws", "127.0.0.1", port)
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let peer = tokio::spawn(async move {
        let mut peer = WebSocketStream::from_raw_socket(server, SocketRole::Server, None).await;
        // One at the end, and one after the provider's own commit became known.
        assert_eq!(client_frame(&mut peer).await, commit());
        nothing_left(&mut peer).await;
        no_more_audio(peer).await;
    });
    // Preload the actual WebSocket read buffer, rather than relying on TCP scheduling.
    // https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.delta
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
    let mut buffered = Vec::new();
    for frame in [
        json!({"type":"input_audio_buffer.committed","event_id":"event_buffered_commit","item_id":"item_buffered","previous_item_id":null}),
        json!({"type":"conversation.item.input_audio_transcription.delta","event_id":"event_buffered_delta","item_id":"item_buffered","content_index":0,"delta":"Buffered"}),
        json!({"type":"conversation.item.input_audio_transcription.completed","event_id":"event_buffered_final","item_id":"item_buffered","content_index":0,"transcript":"Buffered.","usage":{"type":"duration","seconds":1.75}}),
    ] {
        Frame::message(
            frame.to_string().into_bytes(),
            OpCode::Data(Data::Text),
            true,
        )
        .format(&mut buffered)
        .unwrap();
    }
    let socket = WebSocketStream::from_partially_read(
        MaybeTlsStream::Plain(tcp),
        buffered,
        SocketRole::Client,
        None,
    )
    .await;
    let mut state = super::state::State::default();
    state.input = super::state::Input::Open;
    let mut session = super::Session {
        socket,
        timeout: BOUND,
        state,
        updates: Default::default(),
        end_deadline: None,
        finished: false,
    };
    session.end_input().await.unwrap();
    assert_eq!(
        event(&mut session).await,
        StreamEvent::partial(0, "Buffered".into())
    );
    let Some(StreamUpdate::Usage(increment)) = session.next_update().await else {
        panic!("expected queued usage");
    };
    assert_eq!(increment.len(), 1);
    assert_eq!(increment[0].quantity, "1.75");
    assert_eq!(
        event(&mut session).await,
        StreamEvent::Final {
            segment: 0,
            text: "Buffered.".into(),
            words: vec![]
        }
    );
    let report = finish(&mut session).await;
    assert!(report.failure.is_none());
    assert_eq!(report.measurements, increment);
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn an_empty_buffer_at_the_end_still_waits_for_the_open_vad_item() {
    let (release, wait) = tokio::sync::oneshot::channel();
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_open", None).await;
        delta(&mut peer, "item_open", "Pending").await;
        nothing_left(&mut peer).await;
        wait.await.unwrap();
        completed(&mut peer, "item_open", "Pending.", Value::Null).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1, 2]).await.unwrap();
    event(&mut *session).await;
    session.end_input().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), session.next_update())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    let report = finish(&mut *session).await;
    assert!(report.failure.is_none());
    assert_eq!(report.segments[0].text, "Pending.");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn end_with_new_audio_commits_until_empty_and_waits_for_both_owed_items() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_old", None).await;
        delta(&mut peer, "item_old", "Old").await;
        assert_eq!(
            client_frame(&mut peer).await["type"],
            "input_audio_buffer.append"
        );
        assert_eq!(client_frame(&mut peer).await, commit());
        committed(&mut peer, "item_end", Some("item_old")).await;
        nothing_left(&mut peer).await;
        completed(&mut peer, "item_end", "New.", Value::Null).await;
        completed(&mut peer, "item_old", "Old.", Value::Null).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    session.append_audio(&[2]).await.unwrap();
    session.end_input().await.unwrap();
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert!(report.failure.is_none());
    assert_eq!(
        report
            .segments
            .iter()
            .map(|s| s.text.as_str())
            .collect::<Vec<_>>(),
        ["Old.", "New."]
    );
    assert!(session.append_audio(&[3]).await.is_err());
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn words_said_before_an_older_pause_is_confirmed_are_not_lost_at_the_end() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        // The provider commits the first words at a pause. Its confirmation is
        // still on the way when the last words arrive.
        client_frame(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_first", None).await;
        completed(&mut peer, "item_first", "First.", Value::Null).await;
        assert_eq!(client_frame(&mut peer).await, commit());
        committed(&mut peer, "item_last", Some("item_first")).await;
        completed(&mut peer, "item_last", "Last.", Value::Null).await;
        nothing_left(&mut peer).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    session.append_audio(&[2]).await.unwrap();
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::Final {
            segment: 0,
            text: "First.".into(),
            words: vec![]
        }
    );
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert!(report.failure.is_none());
    assert_eq!(
        report.segments,
        vec![
            Segment::new(0, "First.".into(), vec![]),
            Segment::new(1, "Last.".into(), vec![])
        ]
    );
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn a_provider_that_confirms_every_commit_is_stopped_by_the_end_deadline() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        for item in 0.. {
            // Until the client hangs up.
            match peer.next().await {
                Some(Ok(Message::Text(_))) => {}
                _ => return,
            }
            let id = format!("item_{item}");
            for frame in [
                json!({"type":"input_audio_buffer.committed","item_id":id}),
                json!({"type":"conversation.item.input_audio_transcription.completed","item_id":id,"content_index":0,"transcript":"Again."}),
            ] {
                if peer.send(Message::text(frame.to_string())).await.is_err() {
                    return;
                }
            }
        }
    })
    .await;
    let mut session = OpenAi::new()
        .with_timeout(Duration::from_millis(200))
        .open(request)
        .await
        .unwrap();
    session.append_audio(&[1]).await.unwrap();
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::Unavailable, None);
    assert!(report
        .segments
        .iter()
        .all(|segment| segment.text == "Again."));
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn setup_requires_updated_and_error_refuses_without_waiting_for_timeout() {
    let (request, peer) = fixture(|mut peer| async move {
        // https://developers.openai.com/api/reference/resources/realtime/server-events#session.created
        send(&mut peer, json!({"type":"session.created","event_id":"event_created","session":{"id":"sess_fixture","type":"realtime"}})).await;
        error(&mut peer, Some("fixture_setup_refused")).await;
        no_more_audio(peer).await;
    }).await;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        OpenAi::new().with_timeout(BOUND).open(request),
    )
    .await
    .unwrap();
    let Err(EngineFailure::Classified {
        outcome,
        provider_code,
        message,
        ..
    }) = result
    else {
        panic!("setup should fail");
    };
    assert_eq!(outcome, ClassifiedOutcome::Refused);
    assert_eq!(provider_code.as_deref(), Some("fixture_setup_refused"));
    assert!(!message.contains("private vendor detail"));
    peer.await.unwrap();
}

#[tokio::test]
async fn billing_codes_classify_stream_setup_and_session_errors() {
    for (started, code) in [
        (false, "credit_balance_exhausted"),
        (true, "insufficient_quota"),
    ] {
        let (request, peer) = fixture(move |mut peer| async move {
            if started {
                ready(&mut peer).await;
            }
            error(&mut peer, Some(code)).await;
            no_more_audio(peer).await;
        })
        .await;
        let result = OpenAi::new().with_timeout(BOUND).open(request).await;
        let failure = if started {
            let mut session = result.unwrap();
            let Some(StreamUpdate::Finished(report)) = session.next_update().await else {
                panic!("the session must terminate on billing refusal");
            };
            report.failure.unwrap()
        } else {
            let Err(error) = result else {
                panic!("setup must reject billing failure");
            };
            error
        };
        assert!(
            matches!(failure, EngineFailure::Classified {
            outcome: ClassifiedOutcome::Billing, provider_code: Some(ref actual), ..
        } if actual == code),
            "{failure:?}"
        );
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn billing_and_auth_http_refusals_classify_stream_upgrade_errors() {
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    for (status, code, expected, retry) in [
        (
            401,
            "invalid_api_key",
            ClassifiedOutcome::CredentialInvalid,
            None,
        ),
        (
            429,
            "credit_balance_exhausted",
            ClassifiedOutcome::Billing,
            None,
        ),
        (
            429,
            "rate_limit_exceeded",
            ClassifiedOutcome::RateLimited,
            Some(2300),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("retry-after", "2.3")
                    .set_body_json(json!({"error":{"code":code}})),
            )
            .mount(&server)
            .await;
        let result = OpenAi::new()
            .with_timeout(BOUND)
            .open(StreamEngineRequest {
                base_url: server.uri(),
                credential: EngineCredential::new(
                    vec![],
                    legacy_descriptor("openai").unwrap().auth.unwrap(),
                    InvalidKeyRule::Legacy,
                ),
            })
            .await;
        let Err(EngineFailure::Classified {
            outcome,
            provider_code,
            retry_after_ms,
            ..
        }) = result
        else {
            panic!("expected a classified HTTP refusal");
        };
        assert_eq!(outcome, expected);
        assert_eq!(provider_code.as_deref(), Some(code));
        assert_eq!(retry_after_ms, retry);
    }
}

#[tokio::test]
async fn setup_without_updated_is_bounded_even_after_created() {
    let (request, peer) = fixture(|mut peer| async move {
        send(&mut peer, json!({"type":"session.created","event_id":"event_created","session":{"id":"sess_fixture","type":"realtime"}})).await;
        time_limit_passes().await;
        no_more_audio(peer).await;
    }).await;
    let result = OpenAi::new().with_timeout(BOUND).open(request).await;
    assert!(matches!(
        result,
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::Unavailable,
            retry_after_ms: Some(5000),
            ..
        })
    ));
    peer.await.unwrap();
}

#[tokio::test]
async fn empty_commit_error_before_ack_waits_only_for_preexisting_item() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_before", None).await;
        delta(&mut peer, "item_before", "Before").await;
        client_frame(&mut peer).await;
        assert_eq!(
            client_frame(&mut peer).await["type"],
            "input_audio_buffer.commit"
        );
        // Simulate the documented empty-buffer error without assuming an undocumented code or message.
        error(&mut peer, None).await;
        completed(
            &mut peer,
            "item_before",
            "Before.",
            json!({"type":"duration","seconds":1}),
        )
        .await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    session.append_audio(&[2]).await.unwrap();
    session.end_input().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), finish(&mut *session))
        .await
        .unwrap();
    assert!(report.failure.is_none());
    assert_eq!(report.segments[0].text, "Before.");
    assert_eq!(report.measurements[0].quantity, "1");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn empty_commit_error_before_ack_with_nothing_owed_finishes_at_once() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        assert_eq!(
            client_frame(&mut peer).await["type"],
            "input_audio_buffer.commit"
        );
        error(&mut peer, None).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    session.end_input().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), finish(&mut *session))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::EmptyResult, None);
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn midstream_error_preserves_finals_and_billed_usage() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_final", None).await;
        completed(
            &mut peer,
            "item_final",
            "Kept.",
            json!({"type":"duration","seconds":0.5}),
        )
        .await;
        error(&mut peer, Some("fixture_midstream_refused")).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), finish(&mut *session))
        .await
        .unwrap();
    assert_failure(
        &report,
        ClassifiedOutcome::Refused,
        Some("fixture_midstream_refused"),
    );
    assert_eq!(report.segments[0].text, "Kept.");
    assert_eq!(report.measurements[0].quantity, "0.5");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn an_error_for_something_else_after_the_end_fails_even_with_item_owed() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_final", None).await;
        completed(&mut peer, "item_final", "Kept.", Value::Null).await;
        let audio = client_frame(&mut peer).await;
        assert_eq!(
            client_frame(&mut peer).await["type"],
            "input_audio_buffer.commit"
        );
        committed(&mut peer, "item_end", Some("item_final")).await;
        error_for(&mut peer, audio["event_id"].as_str().unwrap()).await;
        // The client commits again before it reads the error.
        assert_eq!(client_frame(&mut peer).await, commit());
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    session.append_audio(&[2]).await.unwrap();
    session.end_input().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), finish(&mut *session))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::Refused, Some("fixture_refused"));
    assert_eq!(report.segments[0].text, "Kept.");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn a_fault_of_the_provider_after_the_end_does_not_pass_for_an_empty_buffer() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_final", None).await;
        completed(&mut peer, "item_final", "Kept.", Value::Null).await;
        client_frame(&mut peer).await;
        assert_eq!(client_frame(&mut peer).await, commit());
        // It names no event. The last words are still in the buffer.
        send(&mut peer, json!({"type":"error","event_id":"event_fixture_error","error":{"type":"server_error","code":null,"event_id":null,"message":"private vendor detail"}})).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    session.append_audio(&[2]).await.unwrap();
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::Refused, None);
    assert_eq!(report.segments[0].text, "Kept.");
    drop(session);
    peer.await.unwrap();
}

#[test]
fn after_the_end_only_the_answer_to_our_commit_means_that_nothing_is_left() {
    use super::state::{Input, State};
    for (error, empty) in [
        (json!({"type":"invalid_request_error"}), true),
        (
            json!({"type":"server_error","event_id":"end_of_input"}),
            true,
        ),
        (json!({"type":"server_error","event_id":null}), false),
        (
            json!({"type":"invalid_request_error","event_id":"audio"}),
            false,
        ),
        (json!({}), false),
    ] {
        for input in [Input::CommitDue, Input::Committing, Input::Empty] {
            let mut state = State::default();
            state.input = input;
            let result = state.ingest(
                json!({"type":"error","error":error}),
                &mut Default::default(),
            );
            assert_eq!(result.is_ok(), empty, "{error}");
            assert!(!empty || state.drained(), "{error}");
        }
    }
}

#[test]
fn a_draft_longer_than_any_message_fails_the_dictation() {
    let mut state = super::state::State::default();
    let mut updates = Default::default();
    let mut delta = |item: &str, text: String| {
        let frame = json!({"type":"conversation.item.input_audio_transcription.delta","item_id":item,"content_index":0,"delta":text});
        let frame = crate::engine::http::exact_json(frame.to_string()).unwrap();
        state.ingest(frame, &mut updates)
    };
    let full = "x".repeat(cortexkit_role_media::MESSAGE_MAX);
    delta("item_long", full.clone()).unwrap();
    // Each item has a draft of its own.
    delta("item_other", full).unwrap();
    assert!(matches!(
        delta("item_long", "x".into()),
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::MalformedReply,
            ..
        })
    ));
}

#[tokio::test]
async fn failed_item_is_immediate_and_supplies_no_measurement() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer,"item_failed",None).await;
        // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed
        send(&mut peer,json!({"type":"conversation.item.input_audio_transcription.failed","event_id":"event_failed","item_id":"item_failed","content_index":0,"error":{"type":"transcription_error","code":"fixture_item_failed","message":"private vendor detail"}})).await;
        no_more_audio(peer).await;
    }).await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), finish(&mut *session))
        .await
        .unwrap();
    assert_failure(
        &report,
        ClassifiedOutcome::Refused,
        Some("fixture_item_failed"),
    );
    assert!(report.measurements.is_empty());
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn end_with_unclosed_item_is_bounded_and_keeps_prior_finals() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_final", None).await;
        completed(
            &mut peer,
            "item_final",
            "Kept.",
            json!({"type":"duration","seconds":0.1}),
        )
        .await;
        client_frame(&mut peer).await;
        assert_eq!(
            client_frame(&mut peer).await["type"],
            "input_audio_buffer.commit"
        );
        committed(&mut peer, "item_never_closes", Some("item_final")).await;
        nothing_left(&mut peer).await;
        time_limit_passes().await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = OpenAi::new()
        .with_timeout(BOUND)
        .open(request)
        .await
        .unwrap();
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    session.append_audio(&[2]).await.unwrap();
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::Unavailable, None);
    assert_eq!(report.segments[0].text, "Kept.");
    assert_eq!(report.measurements[0].quantity, "0.1");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn response_and_transcription_tokens_are_observed_never_billed() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer,"item_tokens",None).await;
        // https://developers.openai.com/api/reference/resources/realtime/server-events#response.done
        let response = json!({"type":"response.done","event_id":"event_response","response":{"id":"resp_fixture","object":"realtime.response","status":"completed","output":[],"usage":{"total_tokens":30,"input_tokens":20,"output_tokens":10,"input_token_details":{"audio_tokens":12,"text_tokens":8,"cached_tokens":5,"cached_tokens_details":{"audio_tokens":3,"text_tokens":2}},"output_token_details":{"audio_tokens":7,"text_tokens":3}}}});
        send(&mut peer,response.clone()).await;
        send(&mut peer,response).await;
        completed(&mut peer,"item_tokens","Tokens.",json!({"type":"tokens","input_tokens":6,"output_tokens":3,"total_tokens":9,"input_token_details":{"audio_tokens":4,"text_tokens":2}})).await;
        nothing_left(&mut peer).await;
        no_more_audio(peer).await;
    }).await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    let mut increments = Vec::new();
    loop {
        match session.next_update().await.unwrap() {
            StreamUpdate::Usage(measurements) => increments.extend(measurements),
            StreamUpdate::Event(StreamEvent::Final { .. }) => break,
            update => panic!("unexpected update {update:?}"),
        }
    }
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert!(report.failure.is_none());
    assert!(increments
        .iter()
        .chain(&report.measurements)
        .all(|m| m.measure == Measure::Observed
            && m.unit == Unit::Token
            && m.source == Source::VendorReply));
    let mut actual = report
        .measurements
        .iter()
        .map(|m| (m.role.as_str(), m.quantity.as_str()))
        .collect::<Vec<_>>();
    actual.sort();
    assert_eq!(
        actual,
        [
            ("cache_read", "2"),
            ("cached_input_audio", "3"),
            ("input", "10"),
            ("input_audio", "16"),
            ("output", "6"),
            ("output_audio", "7")
        ]
    );
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn whitespace_final_closes_segment_but_is_not_verified_silence() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_whitespace", None).await;
        completed(&mut peer, "item_whitespace", " \t ", Value::Null).await;
        nothing_left(&mut peer).await;
        no_more_audio(peer).await;
    })
    .await;
    let mut session = open(request).await;
    session.append_audio(&[1]).await.unwrap();
    assert_eq!(
        event(&mut *session).await,
        StreamEvent::Final {
            segment: 0,
            text: " \t ".into(),
            words: vec![]
        }
    );
    session.end_input().await.unwrap();
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::EmptyResult, None);
    assert!(report.segments.is_empty());
    assert!(report.measurements.is_empty());
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn blocked_audio_write_is_bounded_and_terminates_with_the_held_totals() {
    let (request, peer) = fixture(|mut peer| async move {
        ready(&mut peer).await;
        client_frame(&mut peer).await;
        committed(&mut peer, "item_final", None).await;
        completed(
            &mut peer,
            "item_final",
            "Kept.",
            json!({"type":"duration","seconds":0.25}),
        )
        .await;
        // Leave the socket unread until the client drops it after the write timeout.
        tokio::time::sleep(Duration::from_secs(2)).await;
    })
    .await;
    let mut session = OpenAi::new()
        .with_timeout(Duration::from_millis(100))
        .open(request)
        .await
        .unwrap();
    session.append_audio(&[1]).await.unwrap();
    event(&mut *session).await;
    let audio = vec![0; 2_097_152];
    let mut blocked = false;
    for _ in 0..32 {
        if session.append_audio(&audio).await.is_err() {
            blocked = true;
            break;
        }
    }
    assert!(
        blocked,
        "unread peer should eventually fill the write buffer"
    );
    let report = finish(&mut *session).await;
    assert_failure(&report, ClassifiedOutcome::Unavailable, None);
    assert_eq!(report.segments[0].text, "Kept.");
    assert_eq!(report.measurements[0].quantity, "0.25");
    drop(session);
    peer.await.unwrap();
}

#[tokio::test]
async fn handshake_uses_the_header_the_credential_descriptor_names() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        // The WebSocket callback requires an owned HTTP response as its error type.
        #[allow(clippy::result_large_err)]
        fn check(
            request: &Request,
            response: Response,
        ) -> Result<Response, tokio_tungstenite::tungstenite::handshake::server::ErrorResponse>
        {
            assert!(request.headers().get("authorization").is_none());
            assert!(request
                .headers()
                .get("x-fixture-key")
                .is_some_and(|value| value.as_bytes() == b"invented-fixture"));
            Ok(response)
        }
        let mut peer = accept_hdr_async(tcp, check).await.unwrap();
        let setup = peer.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(setup.as_str(), EXPECTED_SETUP);
        ready(&mut peer).await;
    });
    let request = StreamEngineRequest {
        base_url: format!("http://{address}/v1/"),
        credential: EngineCredential::new(
            b"invented-fixture".to_vec(),
            crate::engine::AuthDescriptor {
                header: "x-fixture-key".into(),
                scheme: crate::engine::AuthScheme::Raw,
            },
            InvalidKeyRule::Legacy,
        ),
    };
    open(request).await;
    task.await.unwrap();
}
