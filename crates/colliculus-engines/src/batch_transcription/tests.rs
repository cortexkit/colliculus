use super::*;
use crate::{
    engine::{
        polled::tests::Provider, AuthDescriptor, AuthScheme, CancelSlot, Engine, EngineRequest,
        InvalidKeyEvidence, InvalidKeyRule,
    },
    revai::RevAi,
    rows::{compiled_rows, request_url, Family},
    speechmatics::Speechmatics,
};
use cortexkit_role_media::{
    bias::{BiasLimit, BiasTerm, BiasUnit},
    describe::{Kind, LatencyClass},
    jobs::{JobInput, SubmitRequest, TranscribeInput},
};
use serde_json::json;
use wiremock::{
    matchers::{method, path, query_param},
    Mock, MockServer, Request, ResponseTemplate,
};

const ID: &str = "fixture-job";
const AUDIO: &[u8] = &[11, 22, 33, 44];
const ECHO: &str = "private transcript echoed by provider";

#[derive(Clone, Copy)]
enum Vendor {
    Speechmatics,
    RevAi,
}

impl Vendor {
    fn info(
        self,
    ) -> (
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        Family,
        u64,
    ) {
        match self {
            Self::Speechmatics => (
                "speechmatics",
                "enhanced",
                "https://eu1.asr.api.speechmatics.com/v2",
                "/v2/jobs",
                Family::Speechmatics,
                20_000,
            ),
            Self::RevAi => (
                "revai",
                "machine",
                "https://api.rev.ai/speechtotext/v1",
                "/speechtotext/v1/jobs",
                Family::Revai,
                6_000,
            ),
        }
    }

    fn engine(self, server: &MockServer) -> Box<dyn Engine> {
        let transport = Transport {
            timeout: Duration::from_secs(2),
            poll_interval: Duration::ZERO,
            mock_origin: Some(Url::parse(&server.uri()).unwrap()),
            ..Transport::new()
        };
        match self {
            Self::Speechmatics => Box::new(Speechmatics(transport)),
            Self::RevAi => Box::new(RevAi(transport)),
        }
    }

    fn request(self, language: &str, terms: &[&str], invalid_key: InvalidKeyRule) -> EngineRequest {
        let (provider, model, base, expected_path, family, cap) = self.info();
        let row = compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.key() == (Kind::Transcribe, provider.into(), model.into()))
            .unwrap();
        assert_eq!(row.family, family);
        assert_eq!(row.rate_keys, ["rate.input_audio.per_second"]);
        assert_eq!(row.engine.latency_class, LatencyClass::Batch);
        assert_eq!(
            row.engine.bias_limit,
            Some(BiasLimit::new(BiasUnit::Phrase, cap))
        );
        assert!(row
            .engine
            .languages
            .as_ref()
            .unwrap()
            .iter()
            .any(|tag| tag.eq_ignore_ascii_case(language)));
        let url = request_url(base, &row);
        assert_eq!(
            url,
            format!(
                "{}{}",
                Url::parse(base).unwrap().origin().ascii_serialization(),
                expected_path
            )
        );
        EngineRequest {
            url,
            request: SubmitRequest::new(
                "transcription-job".into(),
                Kind::Transcribe,
                JobInput::Transcribe(
                    TranscribeInput::new(common::inline_media("audio/wav", AUDIO))
                        .with_language(language.into()),
                ),
                model.into(),
            ),
            media: AUDIO.to_vec(),
            terms: terms
                .iter()
                .map(|term| BiasTerm::new((*term).into(), 1.0))
                .collect(),
            credential: Some(
                EngineCredential::new(
                    fake_credential(),
                    AuthDescriptor {
                        header: "x-fixture-authentication".into(),
                        scheme: AuthScheme::Bearer,
                    },
                    invalid_key,
                )
                .with_hosts(vec![Url::parse(base)
                    .unwrap()
                    .host_str()
                    .unwrap()
                    .into()]),
            ),
            decoded_duration_ms: 2_304,
            vendor_job: None,
        }
    }

    async fn submit(self, server: &MockServer, reply: Option<Value>) {
        let response = match self {
            Self::Speechmatics => {
                ResponseTemplate::new(201).set_body_json(reply.unwrap_or(json!({"id": ID})))
            }
            Self::RevAi => ResponseTemplate::new(200)
                .set_body_json(reply.unwrap_or(json!({"id": ID, "status": "in_progress"}))),
        };
        mount(server, "POST", self.info().3, response).await;
    }

    fn poll_path(self) -> String {
        format!("{}/{ID}", self.info().3)
    }

    fn result_path(self) -> String {
        format!("{}/transcript", self.poll_path())
    }

    fn terminal(self) -> Value {
        match self {
            Self::Speechmatics => json!({"job": {"id": ID, "status": "done", "duration": 3}}),
            Self::RevAi => json!({"id": ID, "status": "transcribed", "duration_seconds": 2.4}),
        }
    }
}

fn fake_credential() -> Vec<u8> {
    (65..73).collect()
}

fn authenticated(request: &Request) -> bool {
    request
        .headers
        .get("x-fixture-authentication")
        .is_some_and(|header| {
            header.as_bytes() == [b"Bearer ".as_slice(), &fake_credential()].concat()
        })
        && !request.headers.contains_key("authorization")
}

async fn mount(server: &MockServer, verb: &str, route: &str, response: ResponseTemplate) {
    Mock::given(method(verb))
        .and(path(route))
        .respond_with(response)
        .mount(server)
        .await;
}

fn text_response() -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_raw("Words from the recording.", "text/plain; charset=utf-8")
}

fn multipart_options(request: &Request, config: &str, media: &str) -> Value {
    let body = String::from_utf8_lossy(&request.body);
    let boundary = request.headers["content-type"]
        .to_str()
        .unwrap()
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap();
    let file = body
        .split(&format!("--{boundary}"))
        .find(|part| part.contains(&format!("name=\"{media}\"; filename=\"audio.wav\"")))
        .unwrap();
    assert!(file
        .to_ascii_lowercase()
        .contains("content-type: audio/wav"));
    assert!(request.body.windows(AUDIO.len()).any(|part| part == AUDIO));
    let part = body
        .split(&format!("--{boundary}"))
        .find(|part| part.contains(&format!("name=\"{config}\"")))
        .unwrap();
    serde_json::from_str(part.split_once("\r\n\r\n").unwrap().1).unwrap()
}

fn assert_success(report: EngineReport) {
    let JobOutput::Transcribe(output) = report.outcome.unwrap() else {
        panic!("expected a transcript")
    };
    assert_eq!(output.text, "Words from the recording.");
    assert_eq!(output.bias_applied, Some(BiasApplied::new(2, 1, false)));
    assert_eq!(report.vendor_request_id.as_deref(), Some(ID));
    assert_eq!(report.decoded_duration_ms, 2_304);
    assert_eq!(
        report.measurements.unwrap(),
        vec![Measurement::new(
            MeasurementRole::InputAudio,
            Unit::Second,
            "2.304".into(),
            Measure::Billed,
            Source::RequestDerived,
        )]
    );
}

#[tokio::test]
async fn speechmatics_submits_polls_and_reads() {
    let vendor = Vendor::Speechmatics;
    let server = MockServer::start().await;
    vendor.submit(&server, None).await;
    Mock::given(method("GET"))
        .and(path(vendor.poll_path()))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"job": {"id": ID, "status": "running"}})),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    mount(
        &server,
        "GET",
        &vendor.poll_path(),
        ResponseTemplate::new(200).set_body_json(vendor.terminal()),
    )
    .await;
    Mock::given(method("GET"))
        .and(path(vendor.result_path()))
        .and(query_param("format", "txt"))
        .respond_with(text_response())
        .expect(1)
        .mount(&server)
        .await;

    let cancel = CancelSlot::default();
    assert_success(
        vendor
            .engine(&server)
            .run_with_cancel(
                vendor.request(
                    "en_ms",
                    &["Nadia", "one two three four five six seven", "Ming"],
                    InvalidKeyRule::Never,
                ),
                &cancel,
            )
            .await
            .unwrap(),
    );
    assert!(cancel.take().is_none(), "nothing is left to stop");
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests.iter().all(authenticated));
    assert_eq!(
        multipart_options(&requests[0], "config", "data_file"),
        json!({
            "type": "transcription",
            "transcription_config": {"model": "enhanced", "language": "en_ms", "additional_vocab": [
                {"content": "Nadia"}, {"content": "Ming"}
            ]},
        })
    );
}

#[tokio::test]
async fn revai_submits_polls_and_reads_without_registering_cancel() {
    let vendor = Vendor::RevAi;
    let server = MockServer::start().await;
    vendor.submit(&server, None).await;
    mount(
        &server,
        "GET",
        &vendor.poll_path(),
        ResponseTemplate::new(200).set_body_json(vendor.terminal()),
    )
    .await;
    mount(&server, "GET", &vendor.result_path(), text_response()).await;
    let cancel = CancelSlot::default();
    assert_success(
        vendor
            .engine(&server)
            .run_with_cancel(
                vendor.request(
                    "en-GB",
                    &["Nadia", &"x".repeat(35), "Ming"],
                    InvalidKeyRule::Never,
                ),
                &cancel,
            )
            .await
            .unwrap(),
    );
    assert!(cancel.take().is_none());
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(authenticated));
    assert_eq!(requests[2].headers["accept"], "text/plain");
    assert_eq!(
        multipart_options(&requests[0], "options", "media"),
        json!({
            "transcriber": "machine", "language": "en-gb", "custom_vocabularies": [{"phrases": ["Nadia", "Ming"]}],
        })
    );
}

#[tokio::test]
async fn revai_limits_non_english_vocabulary_to_one_thousand_terms() {
    let vendor = Vendor::RevAi;
    let server = MockServer::start().await;
    vendor.submit(&server, Some(vendor.terminal())).await;
    mount(&server, "GET", &vendor.result_path(), text_response()).await;
    let terms = std::iter::once("123")
        .chain(std::iter::repeat_n("Derya", 1000))
        .chain(["Deniz"])
        .collect::<Vec<_>>();
    let outcome = vendor
        .engine(&server)
        .run(vendor.request("tr", &terms, InvalidKeyRule::Never))
        .await
        .unwrap()
        .outcome
        .unwrap();
    let JobOutput::Transcribe(output) = outcome else {
        panic!("expected a transcript")
    };
    assert_eq!(output.bias_applied, Some(BiasApplied::new(1000, 2, false)));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        multipart_options(&requests[0], "options", "media")["custom_vocabularies"][0]["phrases"],
        json!(vec!["Derya"; 1000])
    );
}

async fn refuse_foreign_submission(vendor: Vendor) {
    let server = MockServer::start().await;
    let mut request = vendor.request("en", &[], InvalidKeyRule::Never);
    request.url = format!("https://unlisted.invalid{}", vendor.info().3);
    let result = vendor
        .engine(&server)
        .run(request)
        .await
        .unwrap()
        .outcome
        .unwrap_err();
    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "sent a request outside the credential scope"
    );
    assert!(
        matches!(result, EngineFailure::Passthrough(failure) if failure.code == "credential_scope_mismatch")
    );
}

#[tokio::test]
async fn speechmatics_refuses_foreign_submission_before_send() {
    refuse_foreign_submission(Vendor::Speechmatics).await;
}

#[tokio::test]
async fn revai_refuses_foreign_submission_before_send() {
    refuse_foreign_submission(Vendor::RevAi).await;
}

async fn refuse_foreign_followup(vendor: Vendor, status: bool) {
    let server = MockServer::start().await;
    let foreign = MockServer::start().await;
    vendor.submit(&server, None).await;
    let path = if status {
        vendor.poll_path()
    } else {
        mount(
            &server,
            "GET",
            &vendor.poll_path(),
            ResponseTemplate::new(200).set_body_json(vendor.terminal()),
        )
        .await;
        vendor.result_path()
    };
    mount(
        &server,
        "GET",
        &path,
        ResponseTemplate::new(307).insert_header("location", format!("{}/foreign", foreign.uri())),
    )
    .await;
    let report = vendor
        .engine(&server)
        .run(vendor.request("en", &[], InvalidKeyRule::Never))
        .await
        .unwrap();
    assert!(
        foreign.received_requests().await.unwrap().is_empty(),
        "followed a foreign redirect"
    );
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        if status { 2 } else { 3 }
    );
    assert_outcome(report, Outcome::MalformedReply, None, None);
}

#[tokio::test]
async fn speechmatics_refuses_foreign_poll_redirect() {
    refuse_foreign_followup(Vendor::Speechmatics, true).await;
}

#[tokio::test]
async fn revai_refuses_foreign_poll_redirect() {
    refuse_foreign_followup(Vendor::RevAi, true).await;
}

#[tokio::test]
async fn speechmatics_refuses_foreign_download_redirect() {
    refuse_foreign_followup(Vendor::Speechmatics, false).await;
}

#[tokio::test]
async fn revai_refuses_foreign_download_redirect() {
    refuse_foreign_followup(Vendor::RevAi, false).await;
}

fn assert_outcome(report: EngineReport, expected: Outcome, hint: Option<u64>, code: Option<&str>) {
    assert!(report.measurements.is_none());
    let EngineFailure::Classified {
        outcome,
        message,
        provider_code,
        retry_after_ms,
    } = report.outcome.unwrap_err()
    else {
        panic!("expected a classified provider outcome");
    };
    assert_eq!(outcome, expected);
    assert_eq!(message, common::TRANSCRIPTION_FAILURE);
    assert_eq!(provider_code.as_deref(), code);
    assert_eq!(retry_after_ms, hint);
}

async fn http_error_mapping(vendor: Vendor, body: Value, field: &str, code: &str) {
    let evidence = InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: Some(code.into()),
        error_code_field: Some(field.into()),
    });
    for (status, body, expected, hint) in [
        (401, body, Outcome::CredentialInvalid, None),
        (401, json!({"message": ECHO}), Outcome::Refused, None),
        (403, json!({"message": ECHO}), Outcome::Refused, None),
        (
            429,
            json!({"message": ECHO}),
            Outcome::RateLimited,
            Some(3250),
        ),
        (
            503,
            json!({"message": ECHO}),
            Outcome::Unavailable,
            Some(5000),
        ),
    ] {
        let server = MockServer::start().await;
        mount(
            &server,
            "POST",
            vendor.info().3,
            ResponseTemplate::new(status)
                .set_body_json(body)
                .insert_header("retry-after", "3.25"),
        )
        .await;
        let report = vendor
            .engine(&server)
            .run(vendor.request("en", &[], evidence.clone()))
            .await
            .unwrap();
        assert_outcome(report, expected, hint, None);
    }
}

#[tokio::test]
async fn speechmatics_maps_http_errors_and_rejected_without_echoing_details() {
    let vendor = Vendor::Speechmatics;
    http_error_mapping(
        vendor,
        json!({"code": 401, "error": "Permission Denied", "detail": ECHO}),
        "/error",
        "Permission Denied",
    )
    .await;
    let server = MockServer::start().await;
    vendor.submit(&server, None).await;
    mount(
        &server,
        "GET",
        &vendor.poll_path(),
        ResponseTemplate::new(200).set_body_json(json!({
            "job": {"id": ID, "status": "rejected", "errors": [{"message": ECHO}]}
        })),
    )
    .await;
    let report = vendor
        .engine(&server)
        .run(vendor.request("en", &[], InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_outcome(report, Outcome::Refused, None, None);
}

#[tokio::test]
async fn revai_maps_http_errors_and_billing_without_echoing_details() {
    let vendor = Vendor::RevAi;
    http_error_mapping(
        vendor,
        json!({"status": 401, "title": "Unauthorized", "detail": ECHO}),
        "/title",
        "Unauthorized",
    )
    .await;
    for (reason, outcome, code) in [
        (
            "insufficient_balance",
            Outcome::Billing,
            Some("insufficient_balance"),
        ),
        (
            "invoicing_limit_exceeded",
            Outcome::Billing,
            Some("invoicing_limit_exceeded"),
        ),
        (ECHO, Outcome::Refused, None),
    ] {
        let server = MockServer::start().await;
        vendor.submit(&server, None).await;
        mount(
            &server,
            "GET",
            &vendor.poll_path(),
            ResponseTemplate::new(200).set_body_json(json!({
                "id": ID, "status": "failed", "failure": reason, "failure_detail": ECHO,
            })),
        )
        .await;
        let report = vendor
            .engine(&server)
            .run(vendor.request("en", &[], InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_outcome(report, outcome, None, code);
    }
}

#[tokio::test]
async fn both_reject_url_shaped_job_ids_and_non_text_transcripts() {
    for vendor in [Vendor::Speechmatics, Vendor::RevAi] {
        let server = MockServer::start().await;
        vendor
            .submit(
                &server,
                Some(json!({"id": "https://unlisted.invalid/foreign", "status": "in_progress"})),
            )
            .await;
        let report = vendor
            .engine(&server)
            .run(vendor.request("en", &[], InvalidKeyRule::Never))
            .await
            .unwrap();
        assert!(report.vendor_request_id.is_none());
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert_outcome(report, Outcome::MalformedReply, None, None);

        server.reset().await;
        vendor.submit(&server, None).await;
        mount(
            &server,
            "GET",
            &vendor.poll_path(),
            ResponseTemplate::new(200).set_body_json(vendor.terminal()),
        )
        .await;
        mount(
            &server,
            "GET",
            &vendor.result_path(),
            ResponseTemplate::new(200).set_body_json(json!({"text": ECHO})),
        )
        .await;
        let report = vendor
            .engine(&server)
            .run(vendor.request("en", &[], InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_outcome(report, Outcome::MalformedReply, None, None);
    }
}

#[tokio::test]
async fn an_accepted_job_survives_lost_answers_and_can_be_taken_up_again() {
    for vendor in [Vendor::Speechmatics, Vendor::RevAi] {
        let server = MockServer::start().await;
        vendor.submit(&server, None).await;
        mount(
            &server,
            "GET",
            &vendor.poll_path(),
            ResponseTemplate::new(200).set_body_json(vendor.terminal()),
        )
        .await;
        Mock::given(method("GET"))
            .and(path(vendor.result_path()))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(2)
            .mount(&server)
            .await;
        mount(&server, "GET", &vendor.result_path(), text_response()).await;
        let poll_path = vendor.poll_path();
        let engine = vendor.engine(&server);
        let cancel = match vendor {
            Vendor::Speechmatics => Some(("DELETE", poll_path.as_str())),
            Vendor::RevAi => None,
        };
        Provider {
            server: &server,
            engine: &*engine,
            request: &|| vendor.request("en", &["Nadia"], InvalidKeyRule::Never),
            start: vendor.info().3,
            ask: &poll_path,
            cancel,
            content: "Nadia",
        }
        .check()
        .await;
        if cancel.is_some() {
            let requests = server.received_requests().await.unwrap();
            let last = requests.last().unwrap();
            assert_eq!(last.url.query(), Some("force=true"));
            assert!(authenticated(last));
        }
    }
}
