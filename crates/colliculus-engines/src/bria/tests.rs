use super::*;
use crate::{
    direct_image::tests::*,
    engine::{polled::tests::Provider, EngineFailure},
};
use serde_json::Value;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const API: &str = "https://engine.prod.bria-api.com/v2";
const SUBMIT: &str = "/v2/image/generate";
const STATUS: &str = "/v2/status/bria-job";
const HEADER: &str = "api_token";

fn job(input: Value) -> EngineRequest {
    request(Family::Bria, API, HEADER, input)
}

fn input() -> Value {
    json!({"prompt":"a fern", "aspect_ratio":"5:1"})
}

async fn ticket(server: &MockServer, url: &str) {
    reply(
        server,
        "POST",
        SUBMIT,
        202,
        json!({"request_id":"bria-job", "status_url":url}),
    )
    .await;
}

async fn completed(server: &MockServer, url: &str) {
    reply(
        server,
        "GET",
        STATUS,
        200,
        json!({
            "request_id":"bria-job", "status":"COMPLETED",
            "result":{"image_url":url, "seed":3, "structured_prompt":"{}"}
        }),
    )
    .await;
}

#[tokio::test]
async fn bria_polls_and_downloads_both_formats_at_the_flat_image_rate() {
    for (format, mime, bytes, dimensions) in [
        ("png", "image/png", PNG, (1024, 1024)),
        ("jpeg", "image/jpeg", JPEG, (2, 1)),
    ] {
        let server = MockServer::start().await;
        ticket(
            &server,
            &format!("https://engine.prod.bria-api.com{STATUS}"),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(STATUS))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status":"IN_PROGRESS", "request_id":"bria-job",
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        completed(
            &server,
            "https://bria-datasets.s3.us-east-1.amazonaws.com/result",
        )
        .await;
        Mock::given(method("GET"))
            .and(path("/result"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(bytes))
            .mount(&server)
            .await;

        let mut input = input();
        if format == "jpeg" {
            input["format"] = json!(mime);
            input["resolution"] = json!("1MP");
        }
        let report = Bria(transport(&server)).run(job(input)).await.unwrap();
        assert_image(report, mime, dimensions, "bria-job", json!({}));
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
                ("GET", "/result")
            ]
        );
        assert!(calls[..3].iter().all(|r| r.headers.contains_key(HEADER)));
        assert!(!calls[3].headers.contains_key(HEADER));
        assert_eq!(
            serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
            json!({
                "prompt":"a fern", "aspect_ratio":"5:1", "resolution":"1MP",
                "output_type":format, "sync":false,
            })
        );
    }
}

#[tokio::test]
async fn bria_refuses_a_foreign_status_host_before_send() {
    let server = MockServer::start().await;
    ticket(&server, &format!("https://foreign.example{STATUS}")).await;
    let report = Bria(transport(&server)).run(job(input())).await.unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        1,
        "only the submission may be sent"
    );
    let EngineFailure::Passthrough(failure) = report.outcome.unwrap_err() else {
        panic!("expected a credential scope failure")
    };
    assert_eq!(failure.code, "credential_scope_mismatch");
}

#[tokio::test]
async fn bria_refuses_a_foreign_result_host_before_send() {
    let server = MockServer::start().await;
    ticket(
        &server,
        &format!("https://engine.prod.bria-api.com{STATUS}"),
    )
    .await;
    completed(&server, "https://foreign.example/result").await;
    let report = Bria(transport(&server)).run(job(input())).await.unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        2,
        "the result download must not be sent"
    );
    assert_failure(report, Outcome::MalformedReply, None);
}

#[tokio::test]
async fn bria_classifies_http_errors_without_retaining_vendor_text() {
    for (status, outcome, delay) in [
        (401, Outcome::CredentialInvalid, None),
        (403, Outcome::Refused, None),
        (429, Outcome::RateLimited, Some(7_000)),
        (503, Outcome::Unavailable, Some(5_000)),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path(SUBMIT))
            .respond_with(ResponseTemplate::new(status).insert_header("retry-after", "7")
                .set_body_json(json!({"request_id":"bria-job", "error":{"code":status, "message":"a fern"}})))
            .mount(&server).await;
        let report = Bria(transport(&server)).run(job(input())).await.unwrap();
        assert_failure(report, outcome, delay);
    }
}

#[tokio::test]
async fn bria_stops_on_terminal_status_error() {
    let server = MockServer::start().await;
    ticket(
        &server,
        &format!("https://engine.prod.bria-api.com{STATUS}"),
    )
    .await;
    reply(
        &server,
        "GET",
        STATUS,
        200,
        json!({
            "request_id":"bria-job", "status":"ERROR", "error":{"code":422, "message":"a fern"},
        }),
    )
    .await;
    let report = Bria(transport(&server)).run(job(input())).await.unwrap();
    assert_failure(report, Outcome::Refused, None);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn bria_refuses_unsupported_inputs_before_send() {
    let server = MockServer::start().await;
    let adapter = Bria(transport(&server));
    for (field, value) in [
        ("prompt", json!(" ")),
        ("size", json!("1024x1024")),
        ("aspect_ratio", Value::Null),
        ("aspect_ratio", json!("6:1")),
        ("resolution", json!("4MP")),
        ("resolution", json!("2k")),
        ("quality", json!("high")),
        ("format", json!("image/webp")),
        (
            "references",
            json!([{"mime":"image/png","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}]),
        ),
    ] {
        let mut input = input();
        input[field] = value;
        assert_invalid(adapter.run(job(input)).await, field);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_accepted_bria_job_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    ticket(
        &server,
        &format!("https://engine.prod.bria-api.com{STATUS}"),
    )
    .await;
    completed(
        &server,
        "https://bria-datasets.s3.us-east-1.amazonaws.com/result",
    )
    .await;
    Mock::given(method("GET"))
        .and(path("/result"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/result"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(PNG))
        .mount(&server)
        .await;
    Provider {
        server: &server,
        engine: &Bria(transport(&server)),
        request: &|| job(input()),
        start: SUBMIT,
        ask: STATUS,
        cancel: None,
        content: "a fern",
    }
    .check()
    .await;
}
