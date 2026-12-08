use std::sync::{Arc, Mutex};

use tokio::{net::TcpListener, task::JoinHandle};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{ErrorResponse, Request, Response},
};
use wiremock::{
    matchers::{body_bytes, header, method, path},
    Mock, MockServer, ResponseTemplate,
};

use super::*;

mod voice;
use crate::engine::{AuthDescriptor, AuthScheme, EngineCredential, InvalidKeyRule};
use cortexkit_role_media::usage::{Measure, MeasurementRole as Role, Source, Unit};

fn credential() -> EngineCredential {
    EngineCredential::new(
        b"invented-provider-value".to_vec(),
        AuthDescriptor {
            header: "x-test-auth".into(),
            scheme: AuthScheme::Bearer,
        },
        InvalidKeyRule::Never,
    )
}

fn mint_request(base: String) -> MintRequest {
    MintRequest {
        base_url: base,
        credential: credential(),
        session: SessionConfig::Dictation,
        expires_after_s: 60,
    }
}

fn attach_request(base: String) -> AttachRequest {
    AttachRequest {
        base_url: base,
        credential: credential(),
        call_id: "call_invented".into(),
        expected_session_id: "session_invented".into(),
        purpose: RealtimePurpose::Dictation,
    }
}

// https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create
// IDs and client-secret bytes are invented. The session's binding provenance is
// recorded supplied ruling 3, live test 2026-11-13, rather than a vendor guarantee.
// See the binding provenance in ../../realtime/VENDOR.md, section 1.
const MINT_REPLY: &str = r#"{"value":"invented-client-value","expires_at":1900000060,"session":{"id":"session_invented","type":"realtime"}}"#;
const MINT_BODY: &str = r#"{"session":{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}},"expires_after":{"anchor":"created_at","seconds":60}}"#;

// https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated
// The no-op acknowledgement on attach is recorded supplied ruling 3, live test
// 2026-11-13. An attach need not emit session.created.
// See ../../realtime/VENDOR.md, section 1, for the supplied observation.
const BOUND: &str =
    r#"{"type":"session.updated","session":{"id":"session_invented","type":"realtime"}}"#;

#[test]
fn catalog_urls_preserve_prefix_scheme_and_escape_call_ids() {
    for (base, http, ws) in [
        (
            "https://api.openai.com/v1",
            "https://api.openai.com/v1",
            "wss://api.openai.com/v1",
        ),
        (
            "http://127.0.0.1:8123/catalog/v1/",
            "http://127.0.0.1:8123/catalog/v1",
            "ws://127.0.0.1:8123/catalog/v1",
        ),
    ] {
        assert_eq!(
            mint_url(base).unwrap(),
            format!("{http}/realtime/client_secrets")
        );
        assert_eq!(
            attach_url(base, "call_invented").unwrap(),
            format!("{ws}/realtime?call_id=call_invented")
        );
        assert_eq!(
            hangup_url(base, "call_invented").unwrap(),
            format!("{http}/realtime/calls/call_invented/hangup")
        );
    }
    assert_eq!(
        attach_url("https://api.openai.com/v1", "call/?&=#").unwrap(),
        "wss://api.openai.com/v1/realtime?call_id=call%2F%3F%26%3D%23"
    );
    assert_eq!(
        hangup_url("https://api.openai.com/v1", "call/?&=#").unwrap(),
        "https://api.openai.com/v1/realtime/calls/call%2F%3F&=%23/hangup"
    );
    for base in [
        "https://user@example.invalid/v1",
        "https://example.invalid/v1?private=value",
        "https://example.invalid/v1#fragment",
        "wss://example.invalid/v1",
        "not a URL",
    ] {
        assert!(mint_url(base).is_err());
        assert!(attach_url(base, "call_invented").is_err());
        assert!(hangup_url(base, "call_invented").is_err());
    }
    assert!(hangup_url("https://example.invalid/v1", "..").is_err());
}

#[tokio::test]
async fn mint_pins_body_and_descriptor_header_and_redacts_secret() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/catalog/v1/realtime/client_secrets"))
        .and(header("x-test-auth", "Bearer invented-provider-value"))
        .and(header("content-type", "application/json"))
        .and(body_bytes(MINT_BODY))
        .respond_with(ResponseTemplate::new(200).set_body_raw(MINT_REPLY, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let minted = OpenAi::new()
        .mint(mint_request(format!("{}/catalog/v1", server.uri())))
        .await
        .unwrap();
    assert!(minted.secret.expose() == "invented-client-value");
    assert_eq!(minted.session_id, "session_invented");
    assert_eq!(minted.expires_at, 1_900_000_060);
    let debug = format!("{minted:?}");
    assert!(debug.contains("<redacted>"));
    assert!(!debug.contains("invented-client-value"));
    let requests = server.received_requests().await.unwrap();
    assert!(!requests[0].headers.contains_key("authorization"));
    assert!(!requests[0].url.as_str().contains("invented-provider-value"));
}

#[tokio::test]
async fn mint_rejects_invalid_lifetime_without_request() {
    let server = MockServer::start().await;
    let engine = OpenAi::new();
    for seconds in [0, 9, 61, u64::MAX] {
        let mut request = mint_request(server.uri());
        request.expires_after_s = seconds;
        assert!(
            matches!(engine.mint(request).await, Err(EngineFailure::Passthrough(error)) if error.code == "unsupported")
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn mint_allows_vendor_minimum_and_bounds_an_unanswered_exchange() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_bytes(
            MINT_BODY.replace("\"seconds\":60", "\"seconds\":10"),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(MINT_REPLY, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let mut request = mint_request(server.uri());
    request.expires_after_s = 10;
    OpenAi::new().mint(request).await.unwrap();

    let stalled = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(MINT_REPLY, "application/json")
                .set_delay(Duration::from_secs(5)),
        )
        .expect(1)
        .mount(&stalled)
        .await;
    assert!(matches!(
        OpenAi::new()
            .with_timeout(Duration::from_millis(100))
            .mint(mint_request(stalled.uri()))
            .await,
        Err(EngineFailure::Classified {
            outcome: Outcome::Unavailable,
            retry_after_ms: Some(5_000),
            ..
        })
    ));
}

#[tokio::test]
async fn malformed_mint_and_error_replies_never_quote_secret_or_vendor_message() {
    for body in [
        r#"{"value":"invented-client-value","expires_at":1900000060,"session":{}}"#,
        r#"{"value":"invented-client-value","expires_at":0,"session":{"id":"session_invented"}}"#,
        r#"{"value":"","expires_at":1900000060,"session":{"id":"session_invented"}}"#,
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "application/json"))
            .mount(&server)
            .await;
        let error = OpenAi::new()
            .mint(mint_request(server.uri()))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            EngineFailure::Classified {
                outcome: Outcome::MalformedReply,
                ..
            }
        ));
        assert!(!format!("{error:?}").contains("invented-client-value"));
    }
    let server = MockServer::start().await;
    // https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).set_body_raw(
            r#"{"error":{"code":"insufficient_quota","message":"invented-client-value private echo"}}"#,
            "application/json",
        ))
        .mount(&server).await;
    let error = OpenAi::new()
        .mint(mint_request(server.uri()))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EngineFailure::Classified {outcome: Outcome::Billing, provider_code: Some(code), ..} if code == "insufficient_quota")
    );
    assert!(!format!("{error:?}").contains("private echo"));
    assert!(!format!("{error:?}").contains("invented-client-value"));
}

struct Peer {
    base: String,
    task: JoinHandle<()>,
}

// The WebSocket library fixes the callback's owned HTTP error response type.
#[allow(clippy::result_large_err)]
fn check_upgrade(request: &Request, response: Response) -> Result<Response, ErrorResponse> {
    assert_eq!(request.uri(), "/catalog/v1/realtime?call_id=call_invented");
    assert!(request
        .headers()
        .get("x-test-auth")
        .is_some_and(|value| { value.as_bytes() == b"Bearer invented-provider-value" }));
    assert!(!request.headers().contains_key("authorization"));
    Ok(response)
}

async fn peer(binding: &'static str, frames: Vec<&'static str>) -> Peer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/catalog/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let confirms = binding == BOUND || frames.contains(&BOUND);
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_hdr_async(stream, check_upgrade).await.unwrap();
        let update = socket.next().await.unwrap().unwrap();
        // https://developers.openai.com/api/reference/resources/realtime/client-events#session.update
        // These no-op bytes are pinned independently of the implementation constant.
        assert_eq!(
            update.into_text().unwrap(),
            r#"{"type":"session.update","session":{"type":"realtime"}}"#
        );
        socket.send(Message::text(binding)).await.unwrap();
        for frame in frames {
            socket.send(Message::text(frame)).await.unwrap();
        }
        if confirms {
            socket.close(None).await.unwrap();
            return;
        }
        // A mismatched binding must close our socket, not POST a hangup. Observe
        // both the socket and any new vendor request until the close completes.
        tokio::select! {
            _ = listener.accept() => panic!("unexpected vendor request after binding"),
            _ = socket.next() => {}
        }
    });
    Peer { base, task }
}

#[tokio::test]
async fn attach_confirms_only_updated_id_and_exposes_no_invented_usage() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#session.created
    // A created event alone is not the acknowledgement of our binding update.
    let peer = peer(
        r#"{"type":"session.created","session":{"id":"not_the_mint"}}"#,
        vec![BOUND],
    )
    .await;
    let mut session = OpenAi::new()
        .attach(attach_request(peer.base))
        .await
        .unwrap();
    assert!(session.report().measurements.is_empty());
    assert!(matches!(
        session.next_update().await,
        Some(CallUpdate::Finished(None))
    ));
    assert!(session.next_update().await.is_none());
    peer.task.await.unwrap();
}

#[tokio::test]
async fn attach_keeps_usage_that_precedes_the_binding_acknowledgement() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
    // The phone's audio can precede our no-op session.update acknowledgement.
    let peer = peer(
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_early","content_index":0,"transcript":"hello","usage":{"type":"duration","seconds":0.75}}"#,
        vec![BOUND],
    ).await;
    let mut session = OpenAi::new()
        .attach(attach_request(peer.base))
        .await
        .unwrap();
    assert_eq!(session.report().measurements.len(), 1);
    assert_eq!(session.report().measurements[0].quantity, "0.75");
    assert!(matches!(
        session.next_update().await,
        Some(CallUpdate::TranscriptionActivity)
    ));
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::Usage(measurements)) if measurements.len() == 1 && measurements[0].quantity == "0.75")
    );
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::ItemClosed(id)) if id == "item_early")
    );
    peer.task.await.unwrap();
}

#[tokio::test]
async fn attach_mismatch_or_error_closes_only_its_connection() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated
    // https://developers.openai.com/api/reference/resources/realtime/server-events#error
    for (binding, code) in [
        (
            r#"{"type":"session.updated","session":{"id":"other_session"}}"#,
            None,
        ),
        (r#"{"type":"session.updated","session":{}}"#, None),
        (
            r#"{"type":"error","error":{"code":"fixture_refused","message":"private echo"}}"#,
            Some("fixture_refused"),
        ),
    ] {
        let peer = peer(binding, vec![]).await;
        let result = OpenAi::new().attach(attach_request(peer.base)).await;
        let Err(EngineFailure::Passthrough(error)) = result else {
            panic!("attach did not refuse mismatch")
        };
        assert_eq!(error.code, "vendor_call_mismatch");
        assert!(!format!("{error:?}").contains("private echo"));
        assert_eq!(
            error
                .detail
                .as_ref()
                .and_then(|detail| detail.get("provider_code"))
                .map(String::as_str),
            code
        );
        peer.task.await.unwrap();
    }
}

#[tokio::test]
async fn call_usage_sums_completed_duration_only_and_preserves_other_units_as_observed() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.speech_started
    // https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.speech_stopped
    // https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.delta
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#response.done
    // Duration billing against the routed speech-recognition model is recorded supplied ruling 3,
    // live test 2026-11-13. Each completed item is an increment, not a running total.
    // See ../../realtime/VENDOR.md, section 5, for the supplied observation.
    let first = r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_a","content_index":0,"transcript":"hello","usage":{"type":"duration","seconds":1.25}}"#;
    let response = r#"{"type":"response.done","response":{"id":"response_invented","usage":{"input_tokens":30,"output_tokens":9,"total_tokens":39,"input_token_details":{"audio_tokens":20,"text_tokens":9,"image_tokens":1,"cached_tokens":2},"output_token_details":{"audio_tokens":4,"text_tokens":5}}}}"#;
    let peer = peer(BOUND, vec![
        r#"{"type":"input_audio_buffer.speech_started","audio_start_ms":0,"item_id":"item_a"}"#,
        r#"{"type":"input_audio_buffer.speech_stopped","audio_end_ms":1250,"item_id":"item_a"}"#,
        r#"{"type":"input_audio_buffer.committed","item_id":"item_a","previous_item_id":null}"#,
        r#"{"type":"conversation.item.input_audio_transcription.delta","item_id":"item_a","content_index":0,"delta":"hello"}"#,
        first,
        first,
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_b","content_index":0,"transcript":"again","usage":{"type":"duration","seconds":2.5}}"#,
        r#"{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_c","content_index":0,"transcript":"other units","usage":{"type":"tokens","input_tokens":10,"output_tokens":1,"total_tokens":11,"input_token_details":{"audio_tokens":7,"text_tokens":3}}}"#,
        r#"{"type":"input_audio_buffer.committed","item_id":"item_failed"}"#,
        r#"{"type":"conversation.item.input_audio_transcription.failed","item_id":"item_failed","content_index":0,"error":{"code":"fixture_failed","message":"private echo"}}"#,
        response,
        response,
    ]).await;
    let mut session = OpenAi::new()
        .attach(attach_request(peer.base))
        .await
        .unwrap();
    let mut updates = Vec::new();
    while let Some(update) = session.next_update().await {
        updates.push(update);
    }
    assert!(matches!(updates[0], CallUpdate::SpeechStarted));
    assert!(matches!(updates[1], CallUpdate::SpeechStopped));
    assert_eq!(
        updates
            .iter()
            .filter(|update| matches!(update, CallUpdate::TranscriptionActivity))
            .count(),
        4
    );
    assert_eq!(
        updates
            .iter()
            .filter(|update| matches!(update, CallUpdate::Usage(_)))
            .count(),
        4
    );
    let first_usage = updates
        .iter()
        .position(|update| matches!(update, CallUpdate::Usage(_)))
        .unwrap();
    let first_close = updates
        .iter()
        .position(|update| matches!(update, CallUpdate::ItemClosed(_)))
        .unwrap();
    assert!(first_usage < first_close);
    assert!(updates
        .iter()
        .any(|update| matches!(update, CallUpdate::ItemClosed(id) if id == "item_failed")));
    let report = session.report();
    assert!(report.pending_item_ids.is_empty());
    assert!(report.failure.is_none());
    let billed = report
        .measurements
        .iter()
        .filter(|measurement| measurement.measure == Measure::Billed)
        .collect::<Vec<_>>();
    assert_eq!(billed.len(), 1);
    assert_eq!(billed[0].role, Role::InputAudio);
    assert_eq!(billed[0].unit, Unit::Second);
    assert_eq!(billed[0].quantity, "3.75");
    for (role, quantity) in [
        (Role::InputAudio, "27"),
        (Role::Input, "12"),
        (Role::InputImage, "1"),
        (Role::CacheRead, "2"),
        (Role::OutputAudio, "4"),
        (Role::Output, "6"),
    ] {
        let measurement = report
            .measurements
            .iter()
            .find(|measurement| measurement.role == role && measurement.unit == Unit::Token)
            .unwrap();
        assert_eq!(measurement.measure, Measure::Observed);
        assert_eq!(measurement.source, Source::VendorReply);
        assert_eq!(measurement.quantity, quantity);
    }
    assert_eq!(report.measurements.len(), 7);
    assert_eq!(billed[0].source, Source::VendorReply);
    peer.task.await.unwrap();
}

#[tokio::test]
async fn failed_item_closes_without_measurement_and_error_ends_immediately() {
    // https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed
    // https://developers.openai.com/api/reference/resources/realtime/server-events#error
    let peer = peer(BOUND, vec![
        r#"{"type":"input_audio_buffer.committed","item_id":"item_failed"}"#,
        r#"{"type":"conversation.item.input_audio_transcription.failed","item_id":"item_failed","content_index":0,"error":{"code":"fixture_failed"}}"#,
        r#"{"type":"error","error":{"code":"fixture_refused","message":"private echo"}}"#,
    ]).await;
    let mut session = OpenAi::new()
        .attach(attach_request(peer.base))
        .await
        .unwrap();
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::ItemOpened(id)) if id == "item_failed")
    );
    assert_eq!(session.report().pending_item_ids, ["item_failed"]);
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::ItemClosed(id)) if id == "item_failed")
    );
    assert!(session.report().pending_item_ids.is_empty());
    assert!(session.report().measurements.is_empty());
    assert!(
        matches!(session.next_update().await, Some(CallUpdate::Finished(Some(EngineFailure::Classified {outcome: Outcome::Refused, provider_code: Some(code), ..}))) if code == "fixture_refused")
    );
    assert!(!format!("{:?}", session.report()).contains("private echo"));
    assert!(session.next_update().await.is_none());
    peer.task.await.unwrap();
}

#[tokio::test]
async fn billing_error_terminates_an_attached_session() {
    let peer = peer(
        BOUND,
        vec![r#"{"type":"error","error":{"code":"credit_balance_exhausted"}}"#],
    )
    .await;
    let mut session = OpenAi::new()
        .attach(attach_request(peer.base))
        .await
        .unwrap();
    assert!(matches!(
        session.next_update().await,
        Some(CallUpdate::Finished(Some(EngineFailure::Classified {
            outcome: Outcome::Billing, provider_code: Some(code), ..
        }))) if code == "credit_balance_exhausted"
    ));
    peer.task.await.unwrap();
}

#[tokio::test]
async fn hangup_pins_empty_post_and_ignores_all_http_answers() {
    // https://developers.openai.com/api/reference/resources/realtime/subresources/calls/methods/hangup
    // Statuses/bodies below are deliberately arbitrary: no success or already-ended
    // response is documented, and none may change the cleanup outcome.
    let server = MockServer::start().await;
    for status in [200, 400, 503] {
        let call_id = format!("call_invented_{status}");
        Mock::given(method("POST"))
            .and(path(format!("/catalog/v1/realtime/calls/{call_id}/hangup")))
            .and(header("x-test-auth", "Bearer invented-provider-value"))
            .and(body_bytes(b""))
            .respond_with(ResponseTemplate::new(status).set_body_string("arbitrary non-JSON reply"))
            .expect(1)
            .mount(&server)
            .await;
        OpenAi::new()
            .hangup(HangupRequest {
                base_url: format!("{}/catalog/v1", server.uri()),
                credential: credential(),
                call_id,
            })
            .await
            .unwrap();
    }
    for request in server.received_requests().await.unwrap() {
        assert!(!request.headers.contains_key("authorization"));
        assert!(!request.url.as_str().contains("invented-provider-value"));
    }
}

#[tokio::test]
async fn hangup_timeout_is_bounded_and_does_not_parse_the_reply() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .expect(1)
        .mount(&server)
        .await;
    assert!(matches!(
        OpenAi::new()
            .with_timeout(Duration::from_millis(100))
            .hangup(HangupRequest {
                base_url: server.uri(),
                credential: credential(),
                call_id: "call_invented".into(),
            })
            .await,
        Err(EngineFailure::Classified {
            outcome: Outcome::Unavailable,
            ..
        })
    ));
}

#[tokio::test]
async fn attached_session_hangup_is_one_attempt_with_the_captured_base() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/catalog/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap().into_text().unwrap(),
            BINDING_UPDATE
        );
        socket.send(Message::text(BOUND)).await.unwrap();
        let (mut http, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        loop {
            let mut chunk = [0; 1024];
            let n = http.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            bytes.extend_from_slice(&chunk[..n]);
            if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        captured
            .lock()
            .unwrap()
            .push(String::from_utf8(bytes).unwrap());
        // https://developers.openai.com/api/reference/resources/realtime/subresources/calls/methods/hangup
        http.write_all(b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        socket.close(None).await.unwrap();
    });
    let mut session = OpenAi::new().attach(attach_request(base)).await.unwrap();
    session.hangup().await.unwrap();
    session.hangup().await.unwrap();
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0]
        .starts_with("POST /catalog/v1/realtime/calls/call_invented/hangup HTTP/1.1\r\n"));
    assert!(requests[0].contains("x-test-auth: Bearer invented-provider-value\r\n"));
}

#[test]
fn only_realtime_rows_offer_the_call_boundary() {
    let rows = crate::rows::parse_rows(&crate::rows::COMPILED_ROWS).unwrap();
    let served = rows
        .iter()
        .filter(|row| row.realtime_adapter(Duration::from_secs(1)).is_some())
        .collect::<Vec<_>>();
    assert_eq!(
        served
            .iter()
            .map(|row| (
                row.engine.kind.clone(),
                row.engine.provider.as_str(),
                row.engine.model.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            (
                cortexkit_role_media::describe::Kind::Realtime,
                "openai",
                "gpt-live-transcribe"
            ),
            (
                cortexkit_role_media::describe::Kind::Realtime,
                "openai",
                "gpt-realtime-2.1"
            ),
        ]
    );
}
