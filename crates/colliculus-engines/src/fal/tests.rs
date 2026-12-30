use super::*;
use crate::{
    engine::{
        polled::tests::{unreliable, Provider},
        AuthDescriptor, AuthScheme, ClassifiedOutcome, EngineCredential, EngineFailure,
        InvalidKeyEvidence, InvalidKeyRule,
    },
    rows::{compiled_rows, request_url, Family},
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{JobOutput, SubmitRequest, SynthesizeInput},
    usage::{Measure, MeasurementRole, Source, Unit},
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

mod generation;

const MODEL: &str = "fal-ai/minimax/speech-02-hd";
const ORIGIN: &str = "https://queue.fal.run";
const SUBMIT: &str = "/fal-ai/minimax/speech-02-hd";
const STATUS: &str = "/returned/poll";
const RESULT: &str = "/returned/result";
const CANCEL: &str = "/returned/cancel";
const AUDIO: &str = "/files/returned-audio";
const MEDIA: &[u8] = &[2, 4, 8, 16];

fn fake_credential() -> Vec<u8> {
    (65..73).collect()
}

fn request(text: &str, format: &str, rule: InvalidKeyRule) -> EngineRequest {
    EngineRequest {
        url: format!("{ORIGIN}{SUBMIT}"),
        request: SubmitRequest::new(
            "speech-job".into(),
            Kind::Synthesize,
            JobInput::Synthesize(SynthesizeInput::new(
                text.into(),
                "Wise_Woman".into(),
                format.into(),
            )),
            MODEL.into(),
        ),
        credential: Some(
            EngineCredential::new(
                fake_credential(),
                AuthDescriptor {
                    header: "authorization".into(),
                    scheme: AuthScheme::Key,
                },
                rule,
            )
            .with_hosts(vec![
                "queue.fal.run".into(),
                "fal.run".into(),
                "api.fal.ai".into(),
            ]),
        ),
        media: vec![],
        terms: vec![],
        decoded_duration_ms: 0,
        vendor_job: None,
    }
}

fn adapter(server: &MockServer) -> Fal {
    Fal {
        mock_origin: Some(Url::parse(&server.uri()).unwrap()),
        poll_interval: Duration::ZERO,
        timeout: Duration::from_secs(2),
        ..Fal::new()
    }
}

fn is_authenticated(request: &Request) -> bool {
    request.headers.get("authorization").is_some_and(|header| {
        let expected = [b"Key ".as_slice(), &fake_credential()].concat();
        header.as_bytes() == expected
    })
}

fn ticket(status_url: String, response_url: String, cancel_url: String) -> Value {
    json!({"status":"IN_QUEUE", "request_id":"fixture-request", "queue_position":0, "status_url":status_url, "response_url":response_url, "cancel_url":cancel_url})
}

fn usual_ticket() -> Value {
    ticket(
        format!("{ORIGIN}{STATUS}?logs=1"),
        format!("https://fal.run{RESULT}"),
        format!("{ORIGIN}{CANCEL}"),
    )
}

async fn mock_reply(server: &MockServer, verb: &str, route: &str, status: u16, body: Value) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}

fn completed() -> Value {
    json!({"status":"COMPLETED"})
}

async fn mock_audio(server: &MockServer, mime: &str) {
    Mock::given(method("GET"))
        .and(path(AUDIO))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(MEDIA)
                .insert_header("content-type", mime),
        )
        .mount(server)
        .await;
}

#[test]
fn compiled_row_declares_minimax_speech_and_uses_the_catalog_base() {
    let rows = compiled_rows().unwrap();
    let fal: Vec<_> = rows
        .iter()
        .filter(|row| row.family == Family::Fal && row.engine.kind == Kind::Synthesize)
        .collect();
    assert_eq!(fal.len(), 1);
    let row = fal[0];
    assert_eq!(row.key(), (Kind::Synthesize, "fal".into(), MODEL.into()));
    assert_eq!(row.rate_keys, ["rate.input.per_character"]);
    assert_eq!(row.engine.formats, ["audio/mpeg", "audio/flac"]);
    assert_eq!(row.engine.voices.as_deref().unwrap(), ["Wise_Woman"]);
    assert_eq!(request_url(ORIGIN, row), format!("{ORIGIN}{SUBMIT}"));
}

#[tokio::test]
async fn full_queue_flow_preserves_urls_and_records_priced_unicode_characters() {
    for (mime, codec) in [("audio/mpeg", "mp3"), ("audio/flac", "flac")] {
        let server = MockServer::start().await;
        mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
        let polls = Arc::new(AtomicUsize::new(0));
        Mock::given(method("GET"))
            .and(path(STATUS))
            .respond_with(
                move |_: &Request| match polls.fetch_add(1, Ordering::SeqCst) {
                    0 => ResponseTemplate::new(202)
                        .set_body_json(json!({"status":"IN_QUEUE", "queue_position":2})),
                    1 => ResponseTemplate::new(202).set_body_json(json!({"status":"IN_PROGRESS"})),
                    _ => ResponseTemplate::new(200).set_body_json(completed()),
                },
            )
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path(RESULT))
            .respond_with(ResponseTemplate::new(200).insert_header("x-fal-billable-units", "700")
                .set_body_json(json!({"audio":{"url":format!("https://v3.fal.media{AUDIO}?signature=fake")}})))
            .mount(&server).await;
        mock_audio(&server, mime).await;

        let report = adapter(&server)
            .run(request("aé𝄞", mime, InvalidKeyRule::Never))
            .await
            .unwrap();
        let JobOutput::Synthesize(output) = report.outcome.unwrap() else {
            panic!("expected speech output")
        };
        assert_eq!(output.audio.mime, mime);
        assert_eq!(output.audio.bytes, MEDIA.len() as u64);
        assert_eq!(report.vendor_request_id.as_deref(), Some("fixture-request"));
        let measurements = report.measurements.unwrap();
        assert_eq!(measurements.len(), 1);
        let m = &measurements[0];
        assert_eq!(
            (&m.role, &m.unit, m.quantity.as_str(), m.measure, m.source),
            (
                &MeasurementRole::Input,
                &Unit::Character,
                "3",
                Measure::Billed,
                Source::RequestDerived
            )
        );

        let calls = server.received_requests().await.unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|r| (r.method.as_str(), r.url.path()))
                .collect::<Vec<_>>(),
            [
                ("POST", SUBMIT),
                ("GET", STATUS),
                ("GET", STATUS),
                ("GET", STATUS),
                ("GET", RESULT),
                ("GET", AUDIO)
            ]
        );
        assert_eq!(calls[1].url.query(), Some("logs=1"));
        assert_eq!(calls[5].url.query(), Some("signature=fake"));
        assert!(calls[..5].iter().all(is_authenticated));
        assert!(!calls[5].headers.contains_key("authorization"));
        assert_eq!(
            serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
            json!({
                "text":"aé𝄞", "voice_setting":{"voice_id":"Wise_Woman"}, "audio_setting":{"format":codec}, "output_format":"url"
            })
        );
    }
}

#[tokio::test]
async fn cancel_uses_returned_url_exactly_once_and_authenticates() {
    for (status, body) in [
        (200, "OK"),
        (202, "CANCELLATION_REQUESTED"),
        (400, "ALREADY_COMPLETED"),
    ] {
        let server = MockServer::start().await;
        mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
        let polling = Arc::new(tokio::sync::Notify::new());
        let started = polling.clone();
        Mock::given(method("GET"))
            .and(path(STATUS))
            .respond_with(move |_: &Request| {
                started.notify_one();
                ResponseTemplate::new(202)
                    .set_delay(Duration::from_secs(1))
                    .set_body_json(json!({"status":"IN_QUEUE"}))
            })
            .mount(&server)
            .await;
        mock_reply(&server, "PUT", CANCEL, status, json!({"status":body})).await;

        let cancel = Arc::new(CancelSlot::default());
        let task_slot = cancel.clone();
        let fal = adapter(&server);
        let running = tokio::spawn(async move {
            fal.run_with_cancel(
                request("hello", "audio/mpeg", InvalidKeyRule::Never),
                &task_slot,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), polling.notified())
            .await
            .unwrap();
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        cancel.take().unwrap().await.unwrap();
        assert!(cancel.take().is_none());
        let calls = server.received_requests().await.unwrap();
        let puts: Vec<_> = calls.iter().filter(|r| r.method == Method::PUT).collect();
        assert_eq!(puts.len(), 1);
        assert_eq!(puts[0].url.path(), CANCEL);
        assert!(is_authenticated(puts[0]));
    }
}

#[tokio::test]
async fn refuses_foreign_followup_before_send() {
    let server = MockServer::start().await;
    let mut ticket = usual_ticket();
    ticket["status_url"] = json!(format!("https://queue.fal.run.foreign.invalid{STATUS}"));
    mock_reply(&server, "POST", SUBMIT, 200, ticket).await;
    mock_reply(&server, "GET", STATUS, 200, completed()).await;
    mock_reply(
        &server,
        "GET",
        RESULT,
        200,
        json!({"audio":{"url":format!("https://v3.fal.media{AUDIO}")}}),
    )
    .await;
    mock_audio(&server, "audio/mpeg").await;

    let report = adapter(&server)
        .run(request("hello", "audio/mpeg", InvalidKeyRule::Never))
        .await
        .unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1, "no follow-up request may be sent");
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure)) if failure.code == "credential_scope_mismatch")
    );
}

#[tokio::test]
async fn refuses_foreign_result_media_before_send() {
    let server = MockServer::start().await;
    mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
    mock_reply(&server, "GET", STATUS, 200, completed()).await;
    mock_reply(
        &server,
        "GET",
        RESULT,
        200,
        json!({"audio":{"url":format!("https://v3.fal.media.foreign.invalid{AUDIO}")}}),
    )
    .await;
    mock_audio(&server, "audio/mpeg").await;

    let report = adapter(&server)
        .run(request("hello", "audio/mpeg", InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        3,
        "no download request may be sent"
    );
    // The speech was made, and is billed whether or not it can be fetched.
    assert_eq!(report.measurements.map(|made| made.len()), Some(1));
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::MalformedReply,
            ..
        })
    ));
}

#[tokio::test]
async fn refuses_over_5000_characters_before_send() {
    let server = MockServer::start().await;
    let fal = adapter(&server);
    let refusal = fal
        .run(request(
            &"é".repeat(5001),
            "audio/mpeg",
            InvalidKeyRule::Never,
        ))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "input_too_large");
    assert!(server.received_requests().await.unwrap().is_empty());

    mock_reply(
        &server,
        "POST",
        SUBMIT,
        403,
        json!({"detail":"permission denied"}),
    )
    .await;
    fal.run(request(
        &"é".repeat(5000),
        "audio/mpeg",
        InvalidKeyRule::Never,
    ))
    .await
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn maps_documented_queue_errors_using_the_vault_rule() {
    let vault = InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: None,
        error_code_field: None,
    });
    for (status, body, rule, expected, retry) in [
        (
            401,
            json!({"detail":"rejected"}),
            vault.clone(),
            ClassifiedOutcome::CredentialInvalid,
            None,
        ),
        (
            401,
            json!({"detail":"rejected"}),
            InvalidKeyRule::Never,
            ClassifiedOutcome::Refused,
            None,
        ),
        (
            403,
            json!({"detail":"not permitted"}),
            vault.clone(),
            ClassifiedOutcome::Refused,
            None,
        ),
        (
            403,
            json!({"detail":"User is locked. Reason: Exhausted balance. Top up your balance."}),
            vault.clone(),
            ClassifiedOutcome::Billing,
            None,
        ),
        (
            429,
            json!({"error":"queue limit reached", "request_id":null}),
            vault,
            ClassifiedOutcome::RateLimited,
            Some(3000),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(SUBMIT))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("retry-after", "3")
                    .set_body_json(body),
            )
            .mount(&server)
            .await;
        let report = adapter(&server)
            .run(request("hello", "audio/mpeg", rule))
            .await
            .unwrap();
        let Err(EngineFailure::Classified {
            outcome,
            message,
            provider_code,
            retry_after_ms,
        }) = report.outcome
        else {
            panic!("expected classified error")
        };
        assert_eq!(message, "fal did not return a usable reply");
        assert_eq!(outcome, expected);
        let told =
            (status == 401 && expected == ClassifiedOutcome::Refused).then_some("unauthorized");
        assert_eq!(provider_code.as_deref(), told);
        assert_eq!(retry_after_ms, retry);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn completed_model_errors_never_keep_the_vendor_detail() {
    let server = MockServer::start().await;
    mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
    mock_reply(&server, "GET", STATUS, 200, completed()).await;
    // A model can echo the submitted text in its error detail.
    mock_reply(
        &server,
        "GET",
        RESULT,
        422,
        json!({"detail": "model refused: hello"}),
    )
    .await;
    let fal = adapter(&server);
    let report = fal
        .run(request("hello", "audio/mpeg", InvalidKeyRule::Never))
        .await
        .unwrap();
    assert!(matches!(report.outcome, Err(EngineFailure::Classified {
        outcome: ClassifiedOutcome::Refused, message, ..
    }) if message == "fal did not return a usable reply"));
    assert!(report.measurements.is_none());

    server.reset().await;
    mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
    mock_reply(&server, "GET", STATUS, 200, completed()).await;
    mock_reply(
        &server,
        "GET",
        RESULT,
        499,
        json!({"detail":"Request canceled"}),
    )
    .await;
    let report = fal
        .run(request("hello", "audio/mpeg", InvalidKeyRule::Never))
        .await
        .unwrap();
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure))
        if failure.code == "vendor_cancelled" && failure.message == "fal cancelled the request")
    );
}

#[tokio::test]
async fn download_requires_https_expected_content_type_and_bounded_body() {
    let server = MockServer::start().await;
    mock_audio(&server, "audio/mpeg").await;
    let fal = adapter(&server);
    let refused = fal
        .download(
            &format!("http://fal.media{AUDIO}"),
            "audio/mpeg",
            MEDIA.len(),
        )
        .await
        .map_err(EngineFailure::from);
    assert!(matches!(
        refused,
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::MalformedReply,
            ..
        })
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
    let url = format!("https://fal.media{AUDIO}");
    for (mime, cap) in [("audio/flac", MEDIA.len()), ("audio/mpeg", MEDIA.len() - 1)] {
        let refused = fal
            .download(&url, mime, cap)
            .await
            .map_err(EngineFailure::from);
        assert!(matches!(
            refused,
            Err(EngineFailure::Classified {
                outcome: ClassifiedOutcome::MalformedReply,
                ..
            })
        ));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn an_accepted_job_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
    mock_reply(&server, "GET", STATUS, 200, completed()).await;
    for stumbles in [RESULT, AUDIO] {
        Mock::given(method("GET"))
            .and(path(stumbles))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
    }
    mock_reply(
        &server,
        "GET",
        RESULT,
        200,
        json!({"audio":{"url":format!("https://v3.fal.media{AUDIO}")}}),
    )
    .await;
    mock_audio(&server, "audio/mpeg").await;
    Provider {
        server: &server,
        engine: &adapter(&server),
        request: &|| request("Good morning", "audio/mpeg", InvalidKeyRule::Never),
        start: SUBMIT,
        ask: STATUS,
        cancel: Some(("PUT", CANCEL)),
        content: "Good morning",
    }
    .check()
    .await;
}

#[tokio::test]
async fn only_the_start_is_not_repeated_when_the_connection_breaks_off() {
    let audio = json!({"audio":{"url":format!("https://v3.fal.media{AUDIO}")}});
    let (origin, seen) = unreliable(move |number| match number {
        0 => Some((200, usual_ticket())),
        // The status, its answer lost twice.
        3 => Some((200, completed())),
        // The result, its answer lost once.
        5 => Some((200, audio.clone())),
        // The file, which isn't sound: that ends the job.
        6 => Some((200, json!("not sound"))),
        _ => None,
    })
    .await;
    let engine = Fal {
        mock_origin: Some(Url::parse(&origin).unwrap()),
        poll_interval: Duration::ZERO,
        ..Fal::new()
    };
    let speech = || request("hello", "audio/mpeg", InvalidKeyRule::Never);
    let report = engine.run(speech()).await.unwrap();
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::MalformedReply,
            ..
        })
    ));
    let lines = std::mem::take(&mut *seen.lock().unwrap());
    let sent: Vec<_> = lines
        .iter()
        .map(|line| line.split(['?', ' ']).nth(1).unwrap())
        .collect();
    assert_eq!(
        sent,
        [SUBMIT, STATUS, STATUS, STATUS, RESULT, RESULT, AUDIO]
    );

    // From now on every answer gets lost.
    let slot = CancelSlot::default();
    let report = engine.run_with_cancel(speech(), &slot).await.unwrap();
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: ClassifiedOutcome::Unavailable,
            ..
        })
    ));
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert!(slot.take().is_none());
}

#[tokio::test]
async fn a_failed_job_ends_although_its_status_looks_like_an_overloaded_server() {
    let model_error = json!({"detail":[{"type":"internal_server_error", "msg":"failed"}]});
    let runner_error = json!({"detail":"Request timed out", "error_type":"request_timeout"});
    for (state, error) in [
        (completed(), model_error),
        (
            json!({"status":"COMPLETED", "error":"Request timed out", "error_type":"request_timeout"}),
            runner_error,
        ),
    ] {
        let server = MockServer::start().await;
        mock_reply(&server, "POST", SUBMIT, 200, usual_ticket()).await;
        mock_reply(&server, "GET", STATUS, 200, state).await;
        mock_reply(&server, "GET", RESULT, 504, error).await;
        let report = adapter(&server)
            .run(request("hello", "audio/mpeg", InvalidKeyRule::Never))
            .await
            .unwrap();
        assert!(report.outcome.is_err());
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }
}
