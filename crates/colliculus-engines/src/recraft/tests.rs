use super::*;
use crate::{
    direct_image::vendor_tests::{authenticated, reply, request, transport, PNG},
    engine::{InvalidKeyEvidence, InvalidKeyRule},
};
use cortexkit_role_media::objects::MediaValue;
use wiremock::{MockServer, ResponseTemplate};

const BASE: &str = "https://external.api.recraft.ai/v1";
const HOSTS: &[&str] = &["external.api.recraft.ai"];
const SUBMIT: &str = "/v1/images/generations";
const WEBP: &[u8] = b"RIFF\x16\0\0\0WEBPVP8X\x0a\0\0\0\0\0\0\0\x1f\0\0\x0f\0\0";

fn input() -> ImageInput {
    ImageInput::new("A marmot".into()).with_aspect_ratio("6:10".into())
}

fn attempt(input: ImageInput, rule: InvalidKeyRule) -> EngineRequest {
    request(Family::Recraft, BASE, input, HOSTS, rule)
}

fn adapter(server: &MockServer) -> Recraft {
    Recraft {
        http: transport(server),
    }
}

#[tokio::test]
async fn generates_raster_images_inline_and_records_the_reported_charge() {
    let server = MockServer::start().await;
    for (input, size, format, mime, bytes, credits, measure) in [
        (
            input(),
            "6:10",
            "webp",
            "image/webp",
            WEBP,
            35,
            Measure::Billed,
        ),
        (
            ImageInput::new("A marmot".into())
                .with_size("1024x1024".into())
                .with_format("image/png".into()),
            "1024x1024",
            "png",
            "image/png",
            PNG,
            35,
            Measure::Billed,
        ),
        (
            input(),
            "6:10",
            "webp",
            "image/webp",
            WEBP,
            0,
            Measure::Observed,
        ),
    ] {
        reply(
            &server,
            "POST",
            SUBMIT,
            ResponseTemplate::new(200).set_body_json(json!({
                "created":1, "credits":credits, "data":[{"b64_json":STANDARD.encode(bytes)}],
            })),
        )
        .await;
        let report = adapter(&server)
            .run(attempt(input, InvalidKeyRule::Never))
            .await
            .unwrap();
        let JobOutput::Image(output) = report.outcome.unwrap() else {
            panic!("expected image")
        };
        assert_eq!(output.images.len(), 1);
        let image = &output.images[0];
        assert_eq!(
            (image.mime.as_str(), image.width, image.height),
            (mime, Some(32), Some(16))
        );
        assert!(report.selectors.is_empty());
        assert_eq!(
            report.measurements.unwrap(),
            [Measurement::new(
                MeasurementRole::OutputImage,
                Unit::Image,
                "1".into(),
                measure,
                Source::VendorReply,
            )]
        );

        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        assert!(authenticated(&calls[0], "authorization", b"Bearer "));
        assert_eq!(
            serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
            json!({
                "prompt":"A marmot", "model":"recraftv4_1", "size":size, "n":1,
                "response_format":"b64_json", "image_format":format,
            })
        );
        server.reset().await;
    }
}

#[tokio::test]
async fn refuses_foreign_api_host_before_send() {
    let server = MockServer::start().await;
    let mut attempt = attempt(input(), InvalidKeyRule::Never);
    attempt.url = format!("https://external.api.recraft.ai.foreign.invalid{SUBMIT}");
    let report = adapter(&server).run(attempt).await.unwrap();
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "no request may be sent"
    );
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure)) if failure.code == "credential_scope_mismatch")
    );
}

#[tokio::test]
async fn never_fetches_a_url_only_reply() {
    let server = MockServer::start().await;
    reply(&server, "POST", SUBMIT, ResponseTemplate::new(200).set_body_json(json!({
        "created":1, "credits":35, "data":[{"url":"https://foreign.invalid/images/render.webp"}],
    }))).await;
    let report = adapter(&server)
        .run(attempt(input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: Outcome::MalformedReply,
            ..
        })
    ));
    assert!(report.measurements.is_none());
}

#[tokio::test]
async fn maps_documented_errors_without_keeping_vendor_text() {
    let server = MockServer::start().await;
    for (status, response, rule, expected, retry) in [
        (401, ResponseTemplate::new(401).set_body_string("request unauthorized"),
            InvalidKeyRule::Vault(InvalidKeyEvidence { status: 401, error_code: None, error_code_field: None }), Outcome::CredentialInvalid, None),
        (401, ResponseTemplate::new(401).set_body_string("request unauthorized"), InvalidKeyRule::Never, Outcome::Refused, None),
        (400, ResponseTemplate::new(400).set_body_json(json!({"code":"not_enough_credits", "message":""})),
            InvalidKeyRule::Never, Outcome::Billing, None),
        (400, ResponseTemplate::new(400).set_body_json(json!({"code":"other_error", "message":"echoed prompt"})),
            InvalidKeyRule::Never, Outcome::Refused, None),
        (429, ResponseTemplate::new(429).set_body_json(json!({"code":"rate_limit_exceeded", "message":"too many requests, try again later"})),
            InvalidKeyRule::Never, Outcome::RateLimited, Some(20_000)),
        (429, ResponseTemplate::new(429).insert_header("retry-after", "4"), InvalidKeyRule::Never,
            Outcome::RateLimited, Some(4_000)),
    ] {
        reply(&server, "POST", SUBMIT, response).await;
        let report = adapter(&server).run(attempt(input(), rule)).await.unwrap();
        let told = (status == 401 && expected == Outcome::Refused).then_some("unauthorized");
        assert!(matches!(report.outcome, Err(EngineFailure::Classified { outcome, retry_after_ms, message, provider_code })
            if outcome == expected && retry_after_ms == retry && provider_code.as_deref() == told
                && message == "image provider did not return a usable reply"), "status {status}");
        assert!(report.measurements.is_none());
        server.reset().await;
    }
}

#[tokio::test]
async fn refuses_each_unsupported_image_field_before_send() {
    let server = MockServer::start().await;
    for (input, field) in [
        (
            ImageInput::new("A marmot".into()).with_size("1000x1000".into()),
            "size",
        ),
        (ImageInput::new("A marmot".into()), "size"),
        (input().with_size("1024x1024".into()), "size"),
        (input().with_aspect_ratio("7:5".into()), "aspect_ratio"),
        (input().with_resolution("1k".into()), "resolution"),
        (input().with_quality("fast".into()), "quality"),
        (input().with_format("image/svg+xml".into()), "format"),
        (
            input().with_references(vec![MediaValue::new("image/png".into(), 1, "0".repeat(64))]),
            "references",
        ),
        (
            ImageInput::new("é".repeat(10_001)).with_aspect_ratio("1:1".into()),
            "prompt",
        ),
    ] {
        let refusal = adapter(&server)
            .run(attempt(input, InvalidKeyRule::Never))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
        assert_eq!(
            serde_json::to_value(refusal).unwrap()["detail"]["field"],
            format!("input.{field}")
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
