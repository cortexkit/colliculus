use super::*;
use crate::{
    direct_image::tests::{self as fixtures, *},
    engine::{polled::tests::Provider, InvalidKeyRule},
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const API: &str = "https://api.ideogram.ai/v2";
const SUBMIT: &str = "/v2/image/generate/ideogram-4-6";
const STATUS: &str = "/v2/generations/ideogram-job";
const HEADER: &str = "api-key";
const CREATED: &str = "2024-01-15T09:30:00Z";

fn job(input: Value) -> EngineRequest {
    request(Family::Ideogram, API, HEADER, input)
}

fn input() -> Value {
    json!({"prompt":"a fern", "size":"1024x1024", "quality":"very_low"})
}

async fn ticket(server: &MockServer) {
    reply(
        server,
        "POST",
        SUBMIT,
        200,
        json!({
            "generation_id":"ideogram-job", "generation_kind":"sampling", "seed":3,
        }),
    )
    .await;
}

async fn completed(server: &MockServer, url: &str) {
    reply(server, "GET", STATUS, 200, json!({
            "generation_id":"ideogram-job", "status":"completed", "response_type":"url", "created":CREATED,
        "data":[{"url":url,"prompt":"a fern","resolution":"1024x1024","seed":3,"is_image_safe":true}]
    })).await;
}

#[tokio::test]
async fn ideogram_polls_and_downloads_one_png_with_area_and_quality_selectors() {
    let server = MockServer::start().await;
    ticket(&server).await;
    Mock::given(method("GET"))
        .and(path(STATUS))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "generation_id":"ideogram-job", "status":"pending", "created":CREATED,
        })))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    completed(
        &server,
        "https://ideogram.ai/api/images/ephemeral/result.png",
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/api/images/ephemeral/result.png"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(fixtures::PNG))
        .mount(&server)
        .await;

    let report = Ideogram(transport(&server))
        .run(job(input()))
        .await
        .unwrap();
    assert_image(
        report,
        super::PNG,
        (1024, 1024),
        "ideogram-job",
        json!({
            "resolution":"1k", "quality":"very_low"
        }),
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
            ("GET", "/api/images/ephemeral/result.png"),
        ]
    );
    assert!(calls[..3].iter().all(|r| r.headers.contains_key(HEADER)));
    assert!(!calls[3].headers.contains_key(HEADER));
    assert_eq!(
        serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
        json!({
            "prompt":"a fern", "size":"1024x1024", "quality":"very_low", "async":true, "num_images":1,
        })
    );
}

#[tokio::test]
async fn ideogram_refuses_a_foreign_result_host_before_send() {
    let server = MockServer::start().await;
    ticket(&server).await;
    completed(&server, "https://foreign.example/result.png").await;
    let report = Ideogram(transport(&server))
        .run(job(input()))
        .await
        .unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        2,
        "the result download must not be sent"
    );
    assert_failure(report, Outcome::MalformedReply, None);
}

#[tokio::test]
async fn ideogram_rejects_an_invalid_png_even_with_the_expected_content_type() {
    let server = MockServer::start().await;
    ticket(&server).await;
    completed(&server, "https://ideogram.ai/result.png").await;
    Mock::given(method("GET"))
        .and(path("/result.png"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(b"not an image".as_slice())
                .insert_header("content-type", super::PNG),
        )
        .mount(&server)
        .await;
    let report = Ideogram(transport(&server))
        .run(job(input()))
        .await
        .unwrap();
    assert_failure(report, Outcome::MalformedReply, None);
}

#[tokio::test]
async fn ideogram_classifies_http_errors_without_retaining_vendor_text() {
    for (status, reason, vault_matches, outcome, delay) in [
        (401, "", true, Outcome::CredentialInvalid, None),
        (401, "", false, Outcome::Refused, None),
        (402, "insufficient_funds", true, Outcome::Billing, None),
        (402, "daily_limit", true, Outcome::Refused, None),
        (
            429,
            "inflight_limit",
            true,
            Outcome::RateLimited,
            Some(3_000),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(SUBMIT))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("retry-after", "3")
                    .set_body_json(json!({"error":"a fern", "reject_reason":reason})),
            )
            .mount(&server)
            .await;
        let mut request = job(input());
        if !vault_matches {
            request.credential.as_mut().unwrap().invalid_key = InvalidKeyRule::Never;
        }
        let report = Ideogram(transport(&server)).run(request).await.unwrap();
        assert_failure(report, outcome, delay);
    }
}

#[tokio::test]
async fn ideogram_stops_on_failed_or_unsafe_generation() {
    for response in [
        json!({"generation_id":"ideogram-job", "created":CREATED,
            "status":"failed", "failure_reason":"content_policy_violation"}),
        json!({"generation_id":"ideogram-job", "created":CREATED, "status":"completed", "response_type":"url",
            "data":[{"is_image_safe":false,"prompt":"a fern","resolution":"1024x1024","seed":3}]}),
    ] {
        let server = MockServer::start().await;
        ticket(&server).await;
        reply(&server, "GET", STATUS, 200, response).await;
        let report = Ideogram(transport(&server))
            .run(job(input()))
            .await
            .unwrap();
        assert_failure(report, Outcome::Refused, None);
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn ideogram_refuses_unsupported_inputs_before_send() {
    let server = MockServer::start().await;
    let adapter = Ideogram(transport(&server));
    for (field, value) in [
        ("prompt", json!(" ")),
        ("prompt", json!("é".repeat(10_001))),
        ("size", Value::Null),
        ("size", json!("source")),
        ("size", json!("1k")),
        ("size", json!("auto_4k")),
        ("size", json!("255x256")),
        ("size", json!("1025x1024")),
        ("size", json!("1568x256")),
        ("size", json!("4640x800")),
        ("size", json!("2080x2048")),
        ("aspect_ratio", json!("1:1")),
        ("resolution", json!("2k")),
        ("quality", json!("very_high")),
        ("format", json!("image/jpeg")),
        (
            "references",
            json!([{"mime":"image/png","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}]),
        ),
    ] {
        let mut input = input();
        input[field] = value;
        assert_invalid(adapter.run(job(input)).await, field);
    }
    for size in ["8224x1600", "4128x4096"] {
        let input = json!({"prompt":"a fern", "quality":"high", "size":size});
        assert_invalid(adapter.run(job(input)).await, "size");
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn ideogram_prices_exact_dimensions_by_area_not_by_either_side() {
    for (size, band) in [
        ("1024x1024", "1k"),
        ("2048x512", "1k"),
        ("1056x1024", "2k"),
        ("2048x2048", "2k"),
        ("2048x2080", "4k"),
        ("4096x4096", "4k"),
        ("8192x2048", "4k"),
    ] {
        assert_eq!(
            sizing(&ImageInput::new("a fern".into()).with_size(size.into())).unwrap(),
            (size, "medium", band)
        );
    }
}

#[tokio::test]
async fn an_accepted_ideogram_job_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    ticket(&server).await;
    completed(&server, "https://ideogram.ai/result.png").await;
    Mock::given(method("GET"))
        .and(path("/result.png"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(fixtures::PNG))
        .mount(&server)
        .await;
    Provider {
        server: &server,
        engine: &Ideogram(transport(&server)),
        request: &|| job(input()),
        start: SUBMIT,
        ask: STATUS,
        cancel: None,
        content: "a fern",
    }
    .check()
    .await;
}
