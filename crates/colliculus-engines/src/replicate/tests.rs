use super::*;
use crate::{
    engine::{
        polled::tests::Provider, visual::fixture_mp4, AuthDescriptor, AuthScheme, CancelError,
        EngineCredential, EngineFailure, InvalidKeyEvidence, InvalidKeyRule,
    },
    rows::{compiled_rows, request_url},
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{check_video_output, JobOutput, SubmitRequest},
};
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

const MODEL: &str = "wan-video/wan-2.2-t2v-fast";
const BASE: &str = "https://api.replicate.com/v1";
const CREATE: &str = "/v1/models/wan-video/wan-2.2-t2v-fast/predictions";
const GET: &str = "/v1/predictions/prediction-fixture";
const CANCEL: &str = "/v1/predictions/prediction-fixture/cancel";
const FILE: &str = "/clips/fixture.mp4";

fn fixture_bytes() -> Vec<u8> {
    (65..73).collect()
}

fn request(input: Value, rule: InvalidKeyRule) -> EngineRequest {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == MODEL)
        .unwrap();
    EngineRequest {
        url: request_url(BASE, &row),
        request: SubmitRequest::new(
            "video-job".into(),
            Kind::Video,
            serde_json::from_value(input).unwrap(),
            MODEL.into(),
        ),
        media: vec![],
        terms: vec![],
        credential: Some(
            EngineCredential::new(
                fixture_bytes(),
                AuthDescriptor {
                    header: "authorization".into(),
                    scheme: AuthScheme::Bearer,
                },
                rule,
            )
            .with_hosts(vec!["api.replicate.com".into()]),
        ),
        decoded_duration_ms: 0,
        vendor_job: None,
    }
}

fn adapter(server: &MockServer) -> Replicate {
    Replicate {
        mock_origin: Some(Url::parse(&server.uri()).unwrap()),
        timeout: Duration::from_secs(2),
        poll_interval: Duration::ZERO,
        ..Replicate::new()
    }
}

fn is_authenticated(request: &Request) -> bool {
    request.headers.get("authorization").is_some_and(|header| {
        header.as_bytes() == [b"Bearer ".as_slice(), &fixture_bytes()].concat()
    })
}

fn started(get_host: &str, cancel_host: &str) -> Value {
    json!({"id":"prediction-fixture", "status":"starting", "urls":{
        "get":format!("https://{get_host}{GET}?poll=1"),
        "cancel":format!("https://{cancel_host}{CANCEL}?reason=caller"),
    }})
}

fn succeeded(host: &str) -> Value {
    json!({"status":"succeeded", "output":format!("https://{host}{FILE}?artifact=1"),
        "metrics":{"predict_time":99.5, "total_time":105}})
}

async fn reply(server: &MockServer, verb: &str, route: &str, status: u16, body: Value) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .mount(server)
        .await;
}

#[tokio::test]
async fn wan_polls_downloads_and_bills_one_video_per_prediction() {
    for (duration, frames, host, resolution, ratio) in [
        (5, 81, "replicate.delivery", "480p", "16:9"),
        (7, 113, "files.replicate.delivery", "720p", "9:16"),
    ] {
        let server = MockServer::start().await;
        reply(
            &server,
            "POST",
            CREATE,
            201,
            started("api.replicate.com", "api.replicate.com"),
        )
        .await;
        let polls = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path(GET))
            .respond_with(move |_: &Request| {
                let body = if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                    json!({"status":"processing"})
                } else {
                    succeeded(host)
                };
                ResponseTemplate::new(200).set_body_json(body)
            })
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(FILE))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(fixture_mp4())
                    .insert_header("content-type", "video/mp4"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let mut input = json!({"prompt":"a fern", "duration_s":duration});
        if duration == 7 {
            input["resolution"] = json!(resolution);
            input["aspect_ratio"] = json!(ratio);
            input["audio"] = json!(false);
        }
        let cancel = CancelSlot::default();
        let report = adapter(&server)
            .run_with_cancel(request(input, InvalidKeyRule::Never), &cancel)
            .await
            .unwrap();
        assert!(cancel.take().is_none(), "nothing is left to stop");
        let JobOutput::Video(output) = report.outcome.unwrap() else {
            panic!("expected video")
        };
        check_video_output(&output).unwrap();
        assert_eq!(
            (
                output.video.width,
                output.video.height,
                output.video.duration_ms
            ),
            (Some(32), Some(16), Some(2000))
        );
        assert_eq!(
            report.vendor_request_id.as_deref(),
            Some("prediction-fixture")
        );
        assert_eq!(
            serde_json::to_value(report.selectors).unwrap(),
            json!({"resolution":resolution})
        );
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([
                {"role":"output_video", "unit":"video", "quantity":"1", "measure":"billed", "source":"request_derived"}
            ])
        );
        let calls = server.received_requests().await.unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|r| (r.method.as_str(), r.url.path(), r.url.query()))
                .collect::<Vec<_>>(),
            [
                ("POST", CREATE, None),
                ("GET", GET, Some("poll=1")),
                ("GET", GET, Some("poll=1")),
                ("GET", FILE, Some("artifact=1")),
            ]
        );
        assert!(calls[..3].iter().all(is_authenticated));
        assert!(!calls[3].headers.contains_key("authorization"));
        assert_eq!(
            serde_json::from_slice::<Value>(&calls[0].body).unwrap(),
            json!({"input":{
                "prompt":"a fern", "num_frames":frames, "resolution":resolution, "aspect_ratio":ratio,
            }})
        );
    }
}

#[tokio::test]
async fn refuses_foreign_prediction_hosts_before_send() {
    let server = MockServer::start().await;
    reply(
        &server,
        "POST",
        CREATE,
        201,
        started("foreign.invalid", "foreign.invalid"),
    )
    .await;
    let cancel = CancelSlot::default();
    let report = adapter(&server)
        .run_with_cancel(
            request(
                json!({"prompt":"a fern", "duration_s":5}),
                InvalidKeyRule::Never,
            ),
            &cancel,
        )
        .await
        .unwrap();
    assert!(matches!(
        cancel.take().unwrap().await,
        Err(CancelError::Refused)
    ));
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure))
        if failure.code == "credential_scope_mismatch")
    );
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].url.path(), CREATE);
}

#[tokio::test]
async fn refuses_foreign_download_hosts_before_send() {
    for host in [
        "api.replicate.com",
        "replicate.delivery.foreign.invalid",
        "evilsuffixreplicate.delivery",
    ] {
        let server = MockServer::start().await;
        reply(&server, "POST", CREATE, 201, succeeded(host)).await;
        let report = adapter(&server)
            .run(request(
                json!({"prompt":"a fern", "duration_s":5}),
                InvalidKeyRule::Never,
            ))
            .await
            .unwrap();
        assert!(matches!(
            report.outcome,
            Err(EngineFailure::Classified {
                outcome: Outcome::MalformedReply,
                ..
            })
        ));
        // The video was made, and is billed whether or not it can be fetched.
        assert_eq!(report.measurements.map(|made| made.len()), Some(1));
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].url.path(), CREATE);
    }
}

#[tokio::test]
async fn wan_refuses_unsupported_inputs_before_send() {
    let server = MockServer::start().await;
    for (field, value) in [
        ("audio", json!(true)),
        ("resolution", json!("1080p")),
        ("aspect_ratio", json!("1:1")),
        ("format", json!("video/webm")),
        (
            "references",
            json!([{"mime":"image/png","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}]),
        ),
    ] {
        let mut input = json!({"prompt":"a fern", "duration_s":5});
        input[field] = value;
        let refusal = adapter(&server)
            .run(request(input, InvalidKeyRule::Never))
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

#[tokio::test]
async fn prediction_http_errors_are_classified_without_returning_vendor_detail() {
    let vault = InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: Some("inactive".into()),
        error_code_field: Some("/code".into()),
    });
    for (status, rule, expected, retry) in [
        (401, vault, Outcome::CredentialInvalid, None),
        (401, InvalidKeyRule::Never, Outcome::Refused, None),
        (429, InvalidKeyRule::Never, Outcome::RateLimited, Some(7000)),
        (402, InvalidKeyRule::Never, Outcome::Billing, None),
        (500, InvalidKeyRule::Never, Outcome::Refused, None),
    ] {
        let server = MockServer::start().await;
        let mut response = ResponseTemplate::new(status)
            .set_body_json(json!({"code":"inactive", "detail":"a fern"}));
        if status == 429 {
            response = response.insert_header("retry-after", "7");
        }
        Mock::given(method("POST"))
            .and(path(CREATE))
            .respond_with(response)
            .mount(&server)
            .await;
        let report = adapter(&server)
            .run(request(json!({"prompt":"a fern", "duration_s":5}), rule))
            .await
            .unwrap();
        let EngineFailure::Classified {
            outcome,
            message,
            provider_code,
            retry_after_ms,
        } = report.outcome.unwrap_err()
        else {
            panic!("expected classified failure")
        };
        assert_eq!(outcome, expected);
        assert_eq!(retry_after_ms, retry);
        assert!(!message.contains("a fern"));
        let told = (status == 401 && expected == Outcome::Refused).then_some("unauthorized");
        assert_eq!(provider_code.as_deref(), told);
        assert!(report.measurements.is_none());
    }
}

#[tokio::test]
async fn prediction_terminal_failures_never_download_or_expose_error_text() {
    for (status, code) in [
        ("failed", None),
        ("canceled", Some("vendor_cancelled")),
        ("aborted", Some("vendor_aborted")),
    ] {
        let server = MockServer::start().await;
        reply(
            &server,
            "POST",
            CREATE,
            201,
            started("api.replicate.com", "api.replicate.com"),
        )
        .await;
        let mut failed = succeeded("replicate.delivery");
        failed["status"] = json!(status);
        failed["error"] = json!("a fern");
        reply(&server, "GET", GET, 200, failed).await;
        let report = adapter(&server)
            .run(request(
                json!({"prompt":"a fern", "duration_s":5}),
                InvalidKeyRule::Never,
            ))
            .await
            .unwrap();
        match (report.outcome.unwrap_err(), code) {
            (
                EngineFailure::Classified {
                    outcome: Outcome::Refused,
                    message,
                    provider_code: None,
                    ..
                },
                None,
            ) => assert!(!message.contains("a fern")),
            (EngineFailure::Passthrough(failure), Some(code)) => {
                assert_eq!(failure.code, code);
                assert!(!failure.message.contains("a fern"));
            }
            _ => panic!("unexpected terminal failure"),
        }
        assert!(report.measurements.is_none());
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn an_accepted_prediction_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    reply(
        &server,
        "POST",
        CREATE,
        201,
        started("api.replicate.com", "api.replicate.com"),
    )
    .await;
    let mut done = succeeded("replicate.delivery");
    done["id"] = json!("prediction-fixture");
    reply(&server, "GET", GET, 200, done).await;
    for response in [
        ResponseTemplate::new(503),
        ResponseTemplate::new(429),
        ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
        ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
    ] {
        Mock::given(method("GET"))
            .and(path(FILE))
            .respond_with(response)
            .up_to_n_times(1)
            .mount(&server)
            .await;
    }
    Provider {
        server: &server,
        engine: &adapter(&server),
        request: &|| {
            request(
                json!({"prompt":"a fern", "duration_s":5}),
                InvalidKeyRule::Never,
            )
        },
        start: CREATE,
        ask: GET,
        cancel: Some(("POST", CANCEL)),
        content: "a fern",
    }
    .check()
    .await;
    let calls = server.received_requests().await.unwrap();
    let cancel = calls.last().unwrap();
    assert_eq!(cancel.url.query(), Some("reason=caller"));
    assert!(is_authenticated(cancel));
}
