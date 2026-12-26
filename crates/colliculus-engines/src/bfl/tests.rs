use super::*;
use crate::{
    direct_image::vendor_tests::{authenticated, credential, reply, request, transport, PNG},
    engine::{polled::tests::Provider, CancelSlot, InvalidKeyEvidence, InvalidKeyRule},
};
use cortexkit_role_media::{
    objects::MediaValue,
    usage::{Measure, Source},
};
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

const BASE: &str = "https://api.bfl.ai/v1";
const HOSTS: &[&str] = &["api.bfl.ai", "api.eu.bfl.ai", "api.us.bfl.ai"];
const SUBMIT: &str = "/v1/flux-3.1-image";
const POLL: &str = "/v1/get_result";
const RESULT: &str = "/images/render.png";

fn adapter(server: &MockServer) -> Bfl {
    Bfl {
        http: transport(server),
        poll_interval: Duration::ZERO,
    }
}

fn input() -> ImageInput {
    ImageInput::new("A marmot".into())
        .with_aspect_ratio("9:21".into())
        .with_resolution("8MP".into())
        .with_quality("fast".into())
        .with_format("image/png".into())
}

fn attempt(input: ImageInput) -> EngineRequest {
    request(Family::Bfl, BASE, input, HOSTS, InvalidKeyRule::Never)
}

async fn ticket(server: &MockServer, followup: &str) {
    reply(
        server,
        "POST",
        SUBMIT,
        ResponseTemplate::new(200).set_body_json(json!({
            "id":"render-id", "polling_url":format!("https://{followup}{POLL}?id=render-id"),
            "cost":3.3, "input_mp":0, "output_mp":8
        })),
    )
    .await;
}

fn ready(result: &str) -> Value {
    json!({"id":"render-id", "status":"Ready", "result":{"sample":result}, "cost":3.3})
}

#[tokio::test]
async fn polls_the_returned_url_and_downloads_a_keyless_image() {
    let server = MockServer::start().await;
    ticket(&server, "api.us.bfl.ai").await;
    let polls = AtomicUsize::new(0);
    Mock::given(method("GET"))
        .and(path(POLL))
        .respond_with(move |_: &Request| {
            ResponseTemplate::new(200).set_body_json(match polls.fetch_add(1, Ordering::SeqCst) {
                0 => json!({"status":"Pending"}),
                1 => json!({"status":"Reasoning"}),
                2 => json!({"status":"Generating"}),
                _ => ready(&format!(
                    "https://delivery.us1.bfl.ai{RESULT}?signed=fixture"
                )),
            })
        })
        .mount(&server)
        .await;
    reply(
        &server,
        "GET",
        RESULT,
        ResponseTemplate::new(200).set_body_bytes(PNG),
    )
    .await;

    let cancel = CancelSlot::default();
    let report = adapter(&server)
        .run_with_cancel(attempt(input()), &cancel)
        .await
        .unwrap();
    assert!(
        cancel.take().is_none(),
        "BFL has no documented cancel operation"
    );
    let JobOutput::Image(output) = report.outcome.unwrap() else {
        panic!("expected image")
    };
    let image = &output.images[0];
    assert_eq!(
        (image.mime.as_str(), image.width, image.height),
        ("image/png", Some(32), Some(16))
    );
    assert_eq!(report.vendor_request_id.as_deref(), Some("render-id"));
    assert_eq!(
        report.selectors,
        [
            ("quality".into(), "fast".into()),
            ("resolution".into(), "2_5k".into())
        ]
        .into()
    );
    assert_eq!(
        report.measurements.unwrap(),
        [cortexkit_role_media::usage::Measurement::new(
            MeasurementRole::OutputImage,
            Unit::Image,
            "1".into(),
            Measure::Billed,
            Source::RequestDerived,
        )]
    );

    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.iter().map(|call| call.url.path()).collect::<Vec<_>>(),
        [SUBMIT, POLL, POLL, POLL, POLL, RESULT]
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
        json!({
            "prompt":"A marmot", "aspect_ratio":"9:21", "resolution":"8MP", "mode":"fast", "output_format":"png",
        })
    );
    assert!(calls[..5]
        .iter()
        .all(|call| authenticated(call, "x-key", b"")));
    assert!(calls[1..5]
        .iter()
        .all(|call| call.url.query() == Some("id=render-id")));
    assert_eq!(calls[5].url.query(), Some("signed=fixture"));
    assert!(!calls[5].headers.contains_key("x-key"));
}

#[tokio::test]
async fn refuses_foreign_poll_host_before_send() {
    let server = MockServer::start().await;
    ticket(&server, "api.bfl.ai.foreign.invalid").await;
    let report = adapter(&server).run(attempt(input())).await.unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        1,
        "no poll may be sent"
    );
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure)) if failure.code == "credential_scope_mismatch")
    );
}

#[tokio::test]
async fn refuses_foreign_download_host_before_send() {
    let server = MockServer::start().await;
    for host in [
        "delivery.us1.bfl.ai.foreign.invalid",
        "delivery.extra.us1.bfl.ai",
        "api.bfl.ai",
    ] {
        ticket(&server, "api.bfl.ai").await;
        reply(
            &server,
            "GET",
            POLL,
            ResponseTemplate::new(200).set_body_json(ready(&format!("https://{host}{RESULT}"))),
        )
        .await;
        let report = adapter(&server).run(attempt(input())).await.unwrap();
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            2,
            "no download may be sent"
        );
        // The image was made, and is billed whether or not it can be fetched.
        assert_eq!(report.measurements.map(|made| made.len()), Some(1));
        assert!(matches!(
            report.outcome,
            Err(EngineFailure::Classified {
                outcome: Outcome::MalformedReply,
                ..
            })
        ));
        server.reset().await;
    }
}

#[tokio::test]
async fn refuses_eu_generation_even_when_the_vault_allows_the_host() {
    let server = MockServer::start().await;
    let mut attempt = attempt(input());
    attempt.url = format!("https://api.eu.bfl.ai{SUBMIT}");
    let report = adapter(&server).run(attempt).await.unwrap();
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure)) if failure.code == "credential_scope_mismatch")
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn classifies_http_and_terminal_job_failures_without_vendor_text() {
    let server = MockServer::start().await;
    for (status, rule, expected, retry) in [
        (
            403,
            InvalidKeyRule::Vault(InvalidKeyEvidence {
                status: 403,
                error_code: None,
                error_code_field: None,
            }),
            Outcome::CredentialInvalid,
            None,
        ),
        (403, InvalidKeyRule::Never, Outcome::Refused, None),
        (402, InvalidKeyRule::Never, Outcome::Billing, None),
        (
            429,
            InvalidKeyRule::Never,
            Outcome::RateLimited,
            Some(3_000),
        ),
    ] {
        reply(
            &server,
            "POST",
            SUBMIT,
            ResponseTemplate::new(status)
                .insert_header("retry-after", "3")
                .set_body_json(json!({"detail":"echoed prompt"})),
        )
        .await;
        let mut attempt = attempt(input());
        attempt.credential = Some(credential(Family::Bfl, HOSTS, rule));
        let report = adapter(&server).run(attempt).await.unwrap();
        assert!(
            matches!(report.outcome, Err(EngineFailure::Classified { outcome, retry_after_ms, message, provider_code: None })
            if outcome == expected && retry_after_ms == retry && message == "image provider did not return a usable reply")
        );
        assert!(report.measurements.is_none());
        server.reset().await;
    }
    for (status, expected) in [
        ("Request Moderated", Outcome::Refused),
        ("Content Moderated", Outcome::Refused),
        ("Task not found", Outcome::Refused),
        ("Error", Outcome::Unavailable),
        ("unexpected", Outcome::MalformedReply),
    ] {
        ticket(&server, "api.bfl.ai").await;
        reply(
            &server,
            "GET",
            POLL,
            ResponseTemplate::new(200)
                .set_body_json(json!({"status":status,"details":"echoed prompt"})),
        )
        .await;
        let report = adapter(&server).run(attempt(input())).await.unwrap();
        assert!(
            matches!(report.outcome, Err(EngineFailure::Classified { outcome, message, provider_code: None, .. })
            if outcome == expected && message == "image provider did not return a usable reply")
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
        server.reset().await;
    }
}

#[tokio::test]
async fn refuses_each_unsupported_image_field_before_send() {
    let server = MockServer::start().await;
    for (input, field) in [
        (
            ImageInput::new("A marmot".into()).with_size("1024x1024".into()),
            "size",
        ),
        (input().with_aspect_ratio("1:3".into()), "aspect_ratio"),
        (ImageInput::new("A marmot".into()), "aspect_ratio"),
        (input().with_resolution("4k".into()), "resolution"),
        (input().with_quality("high".into()), "quality"),
        (input().with_format("image/webp".into()), "format"),
        (
            input().with_references(vec![MediaValue::new("image/png".into(), 1, "0".repeat(64))]),
            "references",
        ),
        (
            ImageInput::new(" ".into()).with_aspect_ratio("1:1".into()),
            "prompt",
        ),
    ] {
        let refusal = adapter(&server).run(attempt(input)).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
        assert_eq!(
            serde_json::to_value(refusal).unwrap()["detail"]["field"],
            format!("input.{field}")
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_accepted_job_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    ticket(&server, "api.us.bfl.ai").await;
    let result = ready(&format!("https://delivery.us1.bfl.ai{RESULT}"));
    reply(
        &server,
        "GET",
        POLL,
        ResponseTemplate::new(200).set_body_json(result),
    )
    .await;
    reply(
        &server,
        "GET",
        RESULT,
        ResponseTemplate::new(200).set_body_bytes(PNG),
    )
    .await;
    Provider {
        server: &server,
        engine: &adapter(&server),
        request: &|| attempt(input()),
        start: SUBMIT,
        ask: POLL,
        cancel: None,
        content: "A marmot",
    }
    .check()
    .await;
}
