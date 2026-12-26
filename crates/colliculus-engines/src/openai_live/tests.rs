use super::wire::{command_body, next_event_id, read_event, session_body};
use super::*;
use crate::engine::{AuthDescriptor, AuthScheme, ClassifiedOutcome as Outcome, InvalidKeyRule};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{ErrorResponse, Request, Response},
        Message,
    },
};
use wiremock::{
    matchers::{body_json, header, method, path},
    Mock, MockServer, ResponseTemplate,
};

const HEADER: &str = "x-invented-auth";
const OFFER: &str = "v=0\r\no=- 1 2 IN IP4 192.0.2.10\r\ns=-\r\n";
// The 201 shape from live-webrtc.md, "Create a session": `session.id` and
// `transport.sdp`. The id and answer are invented.
const ANSWER: &str = "v=0\r\no=- 3 4 IN IP4 198.51.100.7\r\ns=-\r\n";
const SESSION: &str = "live_invented";
const TIMEOUT: Duration = Duration::from_secs(2);

fn credential() -> EngineCredential {
    EngineCredential::new(
        b"invented-provider-value".to_vec(),
        AuthDescriptor {
            header: HEADER.into(),
            scheme: AuthScheme::Bearer,
        },
        InvalidKeyRule::Never,
    )
}

fn create<'a>(base_url: &'a str, credential: &'a EngineCredential) -> CreateRequest<'a> {
    CreateRequest {
        base_url,
        credential,
        instructions: "Invented instructions.",
        history: "[1] U: Invented line.",
        voice: "halo",
        offer_sdp: OFFER,
    }
}

fn reply(id: &str, sdp: &str) -> ResponseTemplate {
    ResponseTemplate::new(201).set_body_json(json!({
        "session": {"id": id, "model": MODEL},
        "transport": {"type": "webrtc", "sdp": sdp},
    }))
}

fn outcome(error: &EngineFailure) -> Outcome {
    match error {
        EngineFailure::Classified { outcome, .. } => outcome.clone(),
        _ => panic!("expected a classified error"),
    }
}

#[test]
fn urls_keep_the_catalog_prefix_and_escape_the_session_id() {
    for (base, http, ws) in [
        (
            "https://api.openai.com/v1",
            "https://api.openai.com/v1",
            "wss://api.openai.com/v1",
        ),
        (
            "https://api.openai.com/v1/",
            "https://api.openai.com/v1",
            "wss://api.openai.com/v1",
        ),
    ] {
        assert_eq!(create_url(base).unwrap(), format!("{http}/live/sessions"));
        assert_eq!(
            join_url(base, SESSION).unwrap(),
            format!("{ws}/live/sessions/{SESSION}/attach")
        );
    }
    assert_eq!(
        join_url("https://api.openai.com/v1", "live/?#").unwrap(),
        "wss://api.openai.com/v1/live/sessions/live%2F%3F%23/attach"
    );
    for base in [
        "http://example.invalid/v1",
        "https://user@example.invalid/v1",
        "https://example.invalid/v1?private=value",
        "https://example.invalid/v1#fragment",
        "not a URL",
    ] {
        assert!(create_url(base).is_err(), "{base}");
        assert!(join_url(base, SESSION).is_err(), "{base}");
    }
    for id in ["", "..", &"a".repeat(SESSION_ID_MAX + 1)] {
        assert!(join_url("https://api.openai.com/v1", id).is_err());
    }
}

#[test]
fn session_body_pins_every_startup_choice() {
    let credential = credential();
    assert_eq!(
        session_body(&create("https://api.openai.com/v1", &credential)),
        json!({
            "session": {
                "model": "gpt-live-1.2",
                "instructions": "Invented instructions.",
                "input": [{"type": "message", "role": "developer",
                    "content": [{"type": "input_text", "text": "[1] U: Invented line."}]}],
                "audio": {"output": {"voice": "halo"}},
                "speech_eagerness": "low",
                "delegation": {"type": "client"},
                "store": false,
            },
            "transport": {"type": "webrtc", "sdp": OFFER},
        })
    );
    let mut request = create("https://api.openai.com/v1", &credential);
    request.history = "";
    assert_eq!(session_body(&request)["session"]["input"], json!([]));
}

#[tokio::test]
async fn create_posts_the_offer_with_the_vault_header_and_reads_the_answer() {
    let server = MockServer::start().await;
    let credential = credential();
    let base = format!("{}/v1", server.uri());
    Mock::given(method("POST"))
        .and(path("/v1/live/sessions"))
        .and(header(HEADER, "Bearer invented-provider-value"))
        .and(body_json(session_body(&create(&base, &credential))))
        .respond_with(reply(SESSION, ANSWER))
        .expect(1)
        .mount(&server)
        .await;
    let created = OpenaiLive::new(TIMEOUT)
        .create(create(&base, &credential))
        .await
        .unwrap();
    assert_eq!(created.session_id, SESSION);
    assert_eq!(created.answer_sdp.expose(), ANSWER);
    let debug = format!("{created:?}");
    assert!(!debug.contains("198.51.100.7"), "{debug}");
    let requests = server.received_requests().await.unwrap();
    assert!(!requests[0].headers.contains_key("authorization"));
}

#[tokio::test]
async fn create_reports_refusals_unknown_outcomes_and_unusable_replies_without_quoting_them() {
    let credential = credential();
    let long_id = "a".repeat(SESSION_ID_MAX + 1);
    let long_sdp = format!(
        "v=0\r\n{}",
        "a".repeat(cortexkit_role_media::realtime::SDP_MAX)
    );
    let cases: Vec<(ResponseTemplate, bool, Outcome)> = vec![
        (
            ResponseTemplate::new(400).set_body_json(
                json!({"error":{"code":"invalid_offer","message":"echo 192.0.2.10"}}),
            ),
            true,
            Outcome::Refused,
        ),
        (
            ResponseTemplate::new(429)
                .set_body_json(json!({"error":{"code":"insufficient_quota"}})),
            true,
            Outcome::Billing,
        ),
        (ResponseTemplate::new(503), false, Outcome::Unavailable),
        (ResponseTemplate::new(408), false, Outcome::Unavailable),
        (reply("", ANSWER), false, Outcome::MalformedReply),
        (reply(&long_id, ANSWER), false, Outcome::MalformedReply),
        (reply(SESSION, &long_sdp), false, Outcome::MalformedReply),
        (reply(SESSION, ""), false, Outcome::MalformedReply),
        (
            ResponseTemplate::new(201).set_body_json(json!({"session": {"id": SESSION}})),
            false,
            Outcome::MalformedReply,
        ),
    ];
    for (template, refused, expected) in cases {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(template)
            .expect(1)
            .mount(&server)
            .await;
        let base = server.uri();
        let error = OpenaiLive::new(TIMEOUT)
            .create(create(&base, &credential))
            .await
            .unwrap_err();
        let failure = match &error {
            CreateError::Refused(failure) if refused => failure,
            CreateError::Unknown(failure) if !refused => failure,
            other => panic!("unexpected create outcome {other:?}"),
        };
        assert_eq!(outcome(failure), expected);
        let debug = format!("{error:?}");
        assert!(!debug.contains("192.0.2.10") && !debug.contains("198.51.100.7"));
    }

    let stalled = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(reply(SESSION, ANSWER).set_delay(Duration::from_secs(5)))
        .expect(1)
        .mount(&stalled)
        .await;
    let base = stalled.uri();
    assert!(matches!(
        OpenaiLive::new(Duration::from_millis(100))
            .create(create(&base, &credential))
            .await,
        Err(CreateError::Unknown(_))
    ));
}

// The WebSocket library fixes the callback's owned HTTP error response type.
#[allow(clippy::result_large_err)]
fn check_join(request: &Request, response: Response) -> Result<Response, ErrorResponse> {
    assert_eq!(
        request.uri().to_string(),
        format!("/v1/live/sessions/{SESSION}/attach")
    );
    assert!(request
        .headers()
        .get(HEADER)
        .is_some_and(|value| value.as_bytes() == b"Bearer invented-provider-value"));
    assert!(!request.headers().contains_key("authorization"));
    Ok(response)
}

#[tokio::test]
async fn join_sends_close_and_reads_events_past_reflected_audio() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_hdr_async(stream, check_join).await.unwrap();
        // Event shapes from live-server-controls.md, "Replay on attachment"
        // and the reflected audio section; the payloads are invented.
        for frame in [
            json!({"type":"session.input_audio.append","audio":"AAAA"}),
            json!({"type":"session.output_audio.delta","delta":"AAAA"}),
            json!({"type":"session.started","event_id":"evt_1","session":{"id":SESSION}}),
        ] {
            socket.send(Message::text(frame.to_string())).await.unwrap();
        }
        let close: serde_json::Value =
            serde_json::from_str(&socket.next().await.unwrap().unwrap().into_text().unwrap())
                .unwrap();
        socket
            .send(Message::text(
                json!({"type":"session.closed","event_id":"evt_2","reason":"close_requested",
                    "usage":{"seconds":3}})
                .to_string(),
            ))
            .await
            .unwrap();
        socket.close(None).await.unwrap();
        close
    });
    let credential = credential();
    let mut connection = OpenaiLive::new(TIMEOUT)
        .join(JoinRequest {
            base_url: &base,
            credential: &credential,
            session_id: SESSION,
        })
        .await
        .unwrap();
    assert!(matches!(
        connection.next_event().await,
        Some(LiveEvent::Other { kind, .. }) if kind == "session.started"
    ));
    let event_id = connection.sender().send(Command::Close).await.unwrap();
    assert_eq!(
        connection.next_event().await,
        Some(LiveEvent::Closed {
            reason: Some("close_requested".into()),
            usage: Some(LiveUsage {
                seconds: Some("3".into()),
                ..Default::default()
            }),
        })
    );
    assert_eq!(connection.next_event().await, None);
    assert_eq!(
        peer.await.unwrap(),
        json!({"event_id": event_id, "type": "session.close"})
    );
}

#[tokio::test]
async fn join_failure_is_unavailable() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    drop(listener);
    let credential = credential();
    let error = OpenaiLive::new(TIMEOUT)
        .join(JoinRequest {
            base_url: &base,
            credential: &credential,
            session_id: SESSION,
        })
        .await
        .err()
        .unwrap();
    assert_eq!(outcome(&error), Outcome::Unavailable);
}

#[test]
fn closed_usage_keeps_the_vendor_numbers_as_decimals() {
    // The final usage the probe call's `session.closed` carried, and the
    // `session.usage.updated` shape from live-conv.md, "Usage and graceful
    // close"; the fractional and unusable values are invented.
    let closed = read_event(
        br#"{"type":"session.closed","event_id":"evt_9","reason":"close_requested",
            "usage":{"active_seconds":111,"paused_seconds":0,"seconds":111,"extra":1}}"#,
    );
    assert_eq!(
        closed,
        Some(LiveEvent::Closed {
            reason: Some("close_requested".into()),
            usage: Some(LiveUsage {
                active_seconds: Some("111".into()),
                paused_seconds: Some("0".into()),
                seconds: Some("111".into()),
            }),
        })
    );
    for (sent, seconds) in [(12.25, "12.25"), (4.300000000000001, "4.3")] {
        assert_eq!(
            LiveUsage::read(
                &json!({"active_seconds": sent, "paused_seconds": -1, "seconds": "12"})
            ),
            LiveUsage {
                active_seconds: Some(seconds.into()),
                paused_seconds: None,
                seconds: None,
            }
        );
    }
    assert_eq!(
        read_event(br#"{"type":"session.closed","reason":"connection_lost"}"#),
        Some(LiveEvent::Closed {
            reason: Some("connection_lost".into()),
            usage: None,
        })
    );
}

#[test]
fn reflected_audio_is_skipped_by_type_and_event_ids_never_repeat() {
    // A payload that is not valid base64 proves the reader never decodes it.
    assert_eq!(
        read_event(br#"{"audio":"not base64 !","type":"session.input_audio.append"}"#),
        None
    );
    assert_eq!(read_event(b"not json"), None);
    let first = next_event_id();
    let second = next_event_id();
    assert_ne!(first, second);
    assert!(first.starts_with("ck_") && first.len() < 64);
}

#[test]
fn only_gpt_live_rows_offer_the_live_adapter() {
    let rows = crate::rows::compiled_rows().unwrap();
    let live: Vec<_> = rows
        .iter()
        .filter(|row| row.openai_live_adapter(TIMEOUT).is_some())
        .map(|row| row.engine.model.as_str())
        .collect();
    assert_eq!(live, [MODEL]);
}

/// The append shapes from `live-conv.md`, "Add context during the
/// conversation" (`type`, `event_id`, `delegation_id`, `content`; a `null`
/// delegation id for session-wide context), and the delegation id example
/// from `live-delegation.md`, "Receive a client delegation".
#[test]
fn appends_carry_their_delegation_id_or_null_and_debug_hides_the_content() {
    let thinking = Command::Thinking {
        delegation_id: None,
        content: "The build passed.".into(),
    };
    assert_eq!(
        command_body(&thinking, "invented_event_1"),
        json!({
            "event_id": "invented_event_1",
            "type": "session.thinking.append",
            "delegation_id": null,
            "content": "The build passed.",
        })
    );
    let commentary = Command::Commentary {
        delegation_id: Some("item_invented".into()),
        content: "The order shipped today.".into(),
    };
    assert_eq!(
        command_body(&commentary, "invented_event_2"),
        json!({
            "event_id": "invented_event_2",
            "type": "session.commentary.append",
            "delegation_id": "item_invented",
            "content": "The order shipped today.",
        })
    );
    assert_eq!(
        command_body(&Command::Close, "invented_event_3"),
        json!({"event_id": "invented_event_3", "type": "session.close"})
    );
    let debug = format!("{thinking:?} {commentary:?}");
    assert!(
        !debug.contains("build") && !debug.contains("shipped"),
        "{debug}"
    );
    assert!(debug.contains("item_invented"));
}
