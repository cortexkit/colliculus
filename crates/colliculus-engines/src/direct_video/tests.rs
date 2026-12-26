use super::*;
use crate::{
    engine::{
        polled::tests::Provider, visual::fixture_mp4, AuthDescriptor, AuthScheme,
        InvalidKeyEvidence, InvalidKeyRule,
    },
    rows::{compiled_rows, request_url},
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{check_video_output, SubmitRequest},
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

const RUNWAY: Case = Case {
    vendor: Vendor::Runway,
    provider: "runway",
    model: "gen4.5",
    base: "https://api.dev.runwayml.com/v1",
    create: "/v1/text_to_video",
    poll: "/v1/tasks/fixture-job",
    result_host: "dnznrvs05pmza.cloudfront.net",
    duration: 5,
};
const LTX: Case = Case {
    vendor: Vendor::Ltx,
    provider: "ltx",
    model: "ltx-2-5-pro",
    base: "https://api.ltx.io/v2",
    create: "/v2/text-to-video",
    poll: "/v2/text-to-video/fixture-job",
    result_host: "storage.googleapis.com",
    duration: 6,
};
const FILE: &str = "/clips/fixture.mp4";

#[derive(Clone, Copy)]
struct Case {
    vendor: Vendor,
    provider: &'static str,
    model: &'static str,
    base: &'static str,
    create: &'static str,
    poll: &'static str,
    result_host: &'static str,
    duration: u64,
}

fn fixture_bytes() -> Vec<u8> {
    (65..73).collect()
}

impl Case {
    fn input(self) -> Value {
        json!({"prompt":"a fern", "duration_s":self.duration})
    }

    fn request(self, input: Value, rule: InvalidKeyRule) -> EngineRequest {
        let row = compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.provider == self.provider && row.engine.model == self.model)
            .unwrap();
        EngineRequest {
            url: request_url(self.base, &row),
            request: SubmitRequest::new(
                "video-job".into(),
                Kind::Video,
                serde_json::from_value(input).unwrap(),
                self.model.into(),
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
                .with_hosts(vec![Url::parse(self.base)
                    .unwrap()
                    .host_str()
                    .unwrap()
                    .into()]),
            ),
            decoded_duration_ms: 0,
            vendor_job: None,
        }
    }

    fn adapter(self, server: &MockServer) -> DirectVideo {
        DirectVideo {
            poll_interval: Duration::ZERO,
            mock_origin: Some(Url::parse(&server.uri()).unwrap()),
            ..DirectVideo::new(self.vendor, Duration::from_secs(2))
        }
    }

    async fn start(self, server: &MockServer) {
        let (status, body) = match self.vendor {
            Vendor::Runway => (
                200,
                json!({"id":"fixture-job", "estimatedCost":{"credits":60}}),
            ),
            Vendor::Ltx => (
                202,
                json!({"id":"fixture-job", "created_at":"2026-01-15T10:00:00Z"}),
            ),
        };
        mock_reply(
            server,
            "POST",
            self.create,
            ResponseTemplate::new(status).set_body_json(body),
        )
        .await;
    }

    fn complete(self, host: &str) -> Value {
        let url = format!("https://{host}{FILE}?artifact=1");
        match self.vendor {
            Vendor::Runway => {
                json!({"id":"fixture-job", "status":"SUCCEEDED", "output":[url], "cost":{"credits":48}})
            }
            Vendor::Ltx => {
                json!({"id":"fixture-job", "status":"completed", "result":{"video_url":url}})
            }
        }
    }

    fn assert_api_headers(self, request: &Request) {
        let auth = request.headers.get("authorization").unwrap();
        assert!(auth.as_bytes() == [b"Bearer ".as_slice(), &fixture_bytes()].concat());
        match self.vendor {
            Vendor::Runway => assert_eq!(request.headers["x-runway-version"], "2024-11-06"),
            Vendor::Ltx => assert!(!request.headers.contains_key("x-runway-version")),
        }
    }
}

async fn mock_reply(server: &MockServer, verb: &str, route: &str, reply: ResponseTemplate) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(reply)
        .mount(server)
        .await;
}

fn assert_classified(report: EngineReport, expected: Outcome, hint: Option<u64>) {
    let Err(EngineFailure::Classified {
        outcome,
        retry_after_ms,
        message,
        provider_code,
    }) = report.outcome
    else {
        panic!("expected classified failure");
    };
    assert_eq!(outcome, expected);
    assert_eq!(retry_after_ms, hint);
    assert!(matches!(
        message.as_str(),
        "Runway did not return usable video" | "LTX did not return usable video"
    ));
    assert_eq!(provider_code, None);
}

#[tokio::test]
async fn runway_polls_downloads_and_uses_final_cost() {
    full_flow(
        RUNWAY,
        json!({"prompt":"a fern", "duration_s":5, "aspect_ratio":"9:16", "audio":false}),
        json!({"model":"gen4.5", "promptText":"a fern", "duration":5, "ratio":"720:1280", "outputFormat":"mp4"}),
        json!({}),
        "4",
        "vendor_reply",
    ).await;
}

#[tokio::test]
async fn ltx_polls_downloads_and_bills_fixed_seconds_at_literal_resolution() {
    full_flow(
        LTX,
        json!({"prompt":"a fern", "duration_s":6, "aspect_ratio":"2:3", "resolution":"1080x1620", "audio":false}),
        json!({"model":"ltx-2-5-pro", "prompt":"a fern", "duration":6, "resolution":"1080x1620", "generate_audio":false}),
        json!({"resolution":"1080x1620"}),
        "6",
        "request_derived",
    ).await;
}

async fn full_flow(
    case: Case,
    input: Value,
    body: Value,
    selectors: Value,
    quantity: &str,
    source: &str,
) {
    let server = MockServer::start().await;
    case.start(&server).await;
    let polls = AtomicUsize::new(0);
    Mock::given(method("GET"))
        .and(path(case.poll))
        .respond_with(move |_: &Request| {
            let pending: &[&str] = match case.vendor {
                Vendor::Runway => &["PENDING", "THROTTLED", "RUNNING"],
                Vendor::Ltx => &["pending", "processing"],
            };
            let body = pending
                .get(polls.fetch_add(1, Ordering::SeqCst))
                .map_or_else(
                    || case.complete(case.result_host),
                    |status| json!({"id":"fixture-job", "status":status}),
                );
            ResponseTemplate::new(200).set_body_json(body)
        })
        .mount(&server)
        .await;
    mock_reply(
        &server,
        "GET",
        FILE,
        ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
    )
    .await;

    let slot = CancelSlot::default();
    let report = case
        .adapter(&server)
        .run_with_cancel(case.request(input, InvalidKeyRule::Never), &slot)
        .await
        .unwrap();
    let JobOutput::Video(output) = report.outcome.unwrap() else {
        panic!("expected video");
    };
    check_video_output(&output).unwrap();
    assert_eq!(output.video.duration_ms, Some(2000));
    assert_eq!(report.vendor_request_id.as_deref(), Some("fixture-job"));
    assert_eq!(serde_json::to_value(report.selectors).unwrap(), selectors);
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([
            {"role":"output_video", "unit":"second", "quantity":quantity, "measure":"billed", "source":source}
        ])
    );

    assert!(slot.take().is_none(), "nothing is left to stop");
    let api_calls = match case.vendor {
        Vendor::Runway => 5,
        Vendor::Ltx => 4,
    };
    let calls = server.received_requests().await.unwrap();
    assert_eq!(calls.len(), api_calls + 1);
    assert_eq!(calls[0].method.as_str(), "POST");
    assert_eq!(calls[0].url.path(), case.create);
    assert_eq!(calls[0].body_json::<Value>().unwrap(), body);
    for call in &calls[1..api_calls] {
        assert_eq!(call.method.as_str(), "GET");
        assert_eq!(call.url.path(), case.poll);
    }
    calls[..api_calls]
        .iter()
        .for_each(|call| case.assert_api_headers(call));
    let file = &calls[api_calls];
    assert_eq!(file.method.as_str(), "GET");
    assert_eq!(file.url.path(), FILE);
    assert_eq!(file.url.query(), Some("artifact=1"));
    assert!(!file.headers.contains_key("authorization"));
    assert!(!file.headers.contains_key("x-runway-version"));
}

#[tokio::test]
async fn runway_refuses_foreign_download_host() {
    refuses_download_host(RUNWAY, LTX.result_host).await;
}

#[tokio::test]
async fn ltx_refuses_foreign_download_host() {
    refuses_download_host(LTX, "storage.googleapis.com.example.invalid").await;
}

async fn refuses_download_host(case: Case, host: &str) {
    let server = MockServer::start().await;
    case.start(&server).await;
    mock_reply(
        &server,
        "GET",
        case.poll,
        ResponseTemplate::new(200).set_body_json(case.complete(host)),
    )
    .await;
    mock_reply(
        &server,
        "GET",
        FILE,
        ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
    )
    .await;
    let report = case
        .adapter(&server)
        .run(case.request(case.input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        2,
        "unlisted download host was contacted"
    );
    assert_classified(report, Outcome::MalformedReply, None);
}

#[tokio::test]
async fn direct_video_refuses_unscoped_api_host() {
    for case in [RUNWAY, LTX] {
        let server = MockServer::start().await;
        let mut request = case.request(case.input(), InvalidKeyRule::Never);
        request.url = format!("https://outside.example.invalid{}", case.create);
        let report = case.adapter(&server).run(request).await.unwrap();
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "unscoped API host was contacted"
        );
        assert!(
            matches!(report.outcome, Err(EngineFailure::Passthrough(failure))
            if failure.code == "credential_scope_mismatch")
        );
    }
}

#[tokio::test]
async fn direct_video_does_not_follow_redirects_or_url_shaped_job_ids() {
    for case in [RUNWAY, LTX] {
        let server = MockServer::start().await;
        mock_reply(
            &server,
            "POST",
            case.create,
            ResponseTemplate::new(307).insert_header("location", format!("{}/other", server.uri())),
        )
        .await;
        let adapter = case.adapter(&server);
        let report = adapter
            .run(case.request(case.input(), InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_classified(report, Outcome::Refused, None);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        server.reset().await;
        mock_reply(
            &server,
            "POST",
            case.create,
            ResponseTemplate::new(202)
                .set_body_json(json!({"id":"https://outside.example.invalid/job"})),
        )
        .await;
        let report = adapter
            .run(case.request(case.input(), InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_classified(report, Outcome::MalformedReply, None);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn direct_video_maps_vault_evidence_and_retry_after_without_vendor_text() {
    for case in [RUNWAY, LTX] {
        let server = MockServer::start().await;
        let (body, error_code, error_code_field) = match case.vendor {
            Vendor::Runway => (json!({"error":"private diagnostic"}), None, None),
            Vendor::Ltx => (
                json!({"type":"error", "error":{"type":"authentication_error", "message":"private diagnostic"}}),
                Some("authentication_error".into()),
                Some("/error/type".into()),
            ),
        };
        let rule = InvalidKeyRule::Vault(InvalidKeyEvidence {
            status: 401,
            error_code,
            error_code_field,
        });
        mock_reply(
            &server,
            "POST",
            case.create,
            ResponseTemplate::new(401).set_body_json(body),
        )
        .await;
        let adapter = case.adapter(&server);
        for (rule, outcome) in [
            (rule.clone(), Outcome::CredentialInvalid),
            (InvalidKeyRule::Never, Outcome::Refused),
        ] {
            let report = adapter.run(case.request(case.input(), rule)).await.unwrap();
            assert_classified(report, outcome, None);
        }
        if matches!(case.vendor, Vendor::Ltx) {
            server.reset().await;
            mock_reply(
                &server,
                "POST",
                case.create,
                ResponseTemplate::new(401)
                    .set_body_json(json!({"type":"error", "error":{"type":"permission_error"}})),
            )
            .await;
            let report = adapter.run(case.request(case.input(), rule)).await.unwrap();
            assert_classified(report, Outcome::Refused, None);
        }

        server.reset().await;
        let body = match case.vendor {
            Vendor::Runway => json!({"error":"private diagnostic"}),
            Vendor::Ltx => {
                json!({"type":"error", "error":{"type":"rate_limit_error", "message":"private diagnostic"}})
            }
        };
        mock_reply(
            &server,
            "POST",
            case.create,
            ResponseTemplate::new(429)
                .set_body_json(body)
                .insert_header("retry-after", "17"),
        )
        .await;
        let report = adapter
            .run(case.request(case.input(), InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_classified(report, Outcome::RateLimited, Some(17_000));
    }
}

#[tokio::test]
async fn runway_failed_task_uses_fixed_message() {
    let server = MockServer::start().await;
    RUNWAY.start(&server).await;
    mock_reply(&server, "GET", RUNWAY.poll, ResponseTemplate::new(200).set_body_json(json!({
        "id":"fixture-job", "status":"FAILED", "failure":"private diagnostic", "failureCode":"SAFETY.TEXT"
    }))).await;
    let report = RUNWAY
        .adapter(&server)
        .run(RUNWAY.request(RUNWAY.input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_classified(report, Outcome::Refused, None);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn ltx_maps_insufficient_funds_from_failed_job() {
    let server = MockServer::start().await;
    LTX.start(&server).await;
    mock_reply(&server, "GET", LTX.poll, ResponseTemplate::new(200).set_body_json(json!({
        "id":"fixture-job", "status":"failed", "error":{"type":"insufficient_funds_error", "message":"private diagnostic"}
    }))).await;
    let report = LTX
        .adapter(&server)
        .run(LTX.request(LTX.input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert!(report.measurements.is_none());
    assert_classified(report, Outcome::Billing, None);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn ltx_refuses_a_job_without_credit_as_billing() {
    let server = MockServer::start().await;
    let body = json!({"type":"error", "error":{"type":"insufficient_funds_error", "message":"private diagnostic"}});
    mock_reply(
        &server,
        "POST",
        LTX.create,
        ResponseTemplate::new(402).set_body_json(body),
    )
    .await;
    let report = LTX
        .adapter(&server)
        .run(LTX.request(LTX.input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_classified(report, Outcome::Billing, None);
}

#[tokio::test]
async fn an_accepted_job_survives_lost_answers_and_can_be_taken_up_again() {
    for case in [RUNWAY, LTX] {
        let server = MockServer::start().await;
        case.start(&server).await;
        mock_reply(
            &server,
            "GET",
            case.poll,
            ResponseTemplate::new(200).set_body_json(case.complete(case.result_host)),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(FILE))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        mock_reply(
            &server,
            "GET",
            FILE,
            ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
        )
        .await;
        let cancel = match case.vendor {
            Vendor::Runway => Some(("DELETE", case.poll)),
            Vendor::Ltx => None,
        };
        Provider {
            server: &server,
            engine: &case.adapter(&server),
            request: &|| case.request(case.input(), InvalidKeyRule::Never),
            start: case.create,
            ask: case.poll,
            cancel,
            content: "a fern",
        }
        .check()
        .await;
        if cancel.is_some() {
            case.assert_api_headers(server.received_requests().await.unwrap().last().unwrap());
        }
    }
}

#[tokio::test]
async fn runway_observes_encoded_seconds_when_final_cost_is_absent() {
    let server = MockServer::start().await;
    RUNWAY.start(&server).await;
    let mut reply = RUNWAY.complete(RUNWAY.result_host);
    reply.as_object_mut().unwrap().remove("cost");
    mock_reply(
        &server,
        "GET",
        RUNWAY.poll,
        ResponseTemplate::new(200).set_body_json(reply),
    )
    .await;
    mock_reply(
        &server,
        "GET",
        FILE,
        ResponseTemplate::new(200).set_body_bytes(fixture_mp4()),
    )
    .await;
    let report = RUNWAY
        .adapter(&server)
        .run(RUNWAY.request(RUNWAY.input(), InvalidKeyRule::Never))
        .await
        .unwrap();
    assert!(report.outcome.is_ok());
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([
            {"role":"output_video", "unit":"second", "quantity":"2.000", "measure":"observed", "source":"provider_measured"}
        ])
    );
}

#[tokio::test]
async fn direct_video_rejects_non_mp4_even_with_video_content_type() {
    for case in [RUNWAY, LTX] {
        let server = MockServer::start().await;
        case.start(&server).await;
        mock_reply(
            &server,
            "GET",
            case.poll,
            ResponseTemplate::new(200).set_body_json(case.complete(case.result_host)),
        )
        .await;
        mock_reply(
            &server,
            "GET",
            FILE,
            ResponseTemplate::new(200).set_body_raw("not an mp4", "video/mp4"),
        )
        .await;
        let report = case
            .adapter(&server)
            .run(case.request(case.input(), InvalidKeyRule::Never))
            .await
            .unwrap();
        assert!(
            report.measurements.is_some(),
            "generation charge remains after an unusable download"
        );
        assert_classified(report, Outcome::MalformedReply, None);
    }
}

#[tokio::test]
async fn runway_refuses_unsupported_inputs_before_submit() {
    let server = MockServer::start().await;
    let adapter = RUNWAY.adapter(&server);
    for (field, value) in [
        ("prompt", json!("")),
        ("prompt", json!("🌱".repeat(501))),
        ("aspect_ratio", json!("1:1")),
        ("aspect_ratio", json!("1280:720")),
        ("resolution", json!("1280x720")),
        ("audio", json!(true)),
        ("format", json!("video/quicktime")),
        (
            "references",
            json!([{"mime":"image/png", "data":"AA==", "bytes":1, "sha256":"0".repeat(64)}]),
        ),
    ] {
        assert_invalid(&adapter, RUNWAY, field, value, None).await;
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn ltx_refuses_unsupported_inputs_before_submit() {
    let server = MockServer::start().await;
    let adapter = LTX.adapter(&server);
    for (field, value) in [
        ("prompt", json!("")),
        ("aspect_ratio", json!("4:3")),
        ("resolution", json!("720p")),
        ("resolution", json!("1920X1080")),
        ("format", json!("video/webm")),
        (
            "references",
            json!([{"mime":"image/png", "data":"AA==", "bytes":1, "sha256":"0".repeat(64)}]),
        ),
    ] {
        assert_invalid(&adapter, LTX, field, value, None).await;
    }
    assert_invalid(
        &adapter,
        LTX,
        "aspect_ratio",
        json!("16:9"),
        Some(("resolution", json!("720x1280"))),
    )
    .await;
    assert!(server.received_requests().await.unwrap().is_empty());
}

async fn assert_invalid(
    adapter: &DirectVideo,
    case: Case,
    field: &str,
    value: Value,
    other: Option<(&str, Value)>,
) {
    let mut input = case.input();
    input[field] = value;
    if let Some((field, value)) = other {
        input[field] = value;
    }
    let error = adapter
        .run(case.request(input, InvalidKeyRule::Never))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.detail.members["field"], format!("input.{field}"));
}

#[test]
fn ltx_declared_resolutions_match_wire_body_and_selectors() {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.family == Family::Ltx)
        .unwrap();
    let declared = row.engine.resolutions.unwrap();
    assert_eq!(declared.len(), 20);
    for resolution in declared {
        let input = JobInput::Video(
            cortexkit_role_media::jobs::VideoInput::new("a fern".into(), 6)
                .with_resolution(resolution.clone()),
        );
        let JobInput::Video(video) = &input else {
            unreachable!()
        };
        let body = ltx::body(video).unwrap();
        assert_eq!(body["resolution"], resolution);
        assert_eq!(body["generate_audio"], true);
        assert_eq!(
            price_selectors(Family::Ltx, &input, &[])["resolution"],
            resolution
        );
    }
}
