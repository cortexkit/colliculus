use super::*;
use crate::engine::{ClassifiedOutcome, EngineFailure};
use cortexkit_role_media::{bias::BiasTerm, jobs::SubmitRequest};
use serde_json::{json, Value};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

pub(crate) fn request(origin: &str, model: &str, terms: &[&str]) -> EngineRequest {
    let row = crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == model)
        .unwrap();
    let prefix = if row.family == crate::rows::Family::Openai {
        "v1"
    } else {
        "v1beta"
    };
    EngineRequest {
        url: crate::rows::request_url(&format!("{}/{prefix}", origin.trim_end_matches('/')), &row),
        request: serde_json::from_value::<SubmitRequest>(json!({
            "client_job_id":"synthetic-job", "kind":"transcribe", "model":model,
            "input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)},
                "language":"EN-US", "bias":{"terms":[{"text":"not kept","weight":1.0}],"prompt":"PACK_PROMPT_MUST_NOT_LEAVE"}}
        })).unwrap(),
        media: vec![0, 255, 128, 1],
        terms: terms.iter().map(|text| BiasTerm::new((*text).into(), 1.0)).collect(),
        credential: None,
        decoded_duration_ms: 1501,
    }
}

pub(crate) fn billed(role: &str, unit: &str, quantity: &str) -> Value {
    json!({"role":role,"unit":unit,"quantity":quantity,"measure":"billed","source":"vendor_reply"})
}

pub(crate) fn observed(quantity: &str) -> Value {
    json!({"role":"input_audio","unit":"second","quantity":quantity,"measure":"observed","source":"provider_measured"})
}

pub(crate) fn assert_failure(
    report: &EngineReport,
    expected: ClassifiedOutcome,
    code: Option<&str>,
    delay: Option<u64>,
) {
    let Err(EngineFailure::Classified {
        outcome,
        provider_code,
        retry_after_ms,
        ..
    }) = &report.outcome
    else {
        panic!("expected classified failure");
    };
    assert_eq!(outcome, &expected);
    assert_eq!(provider_code.as_deref(), code);
    assert_eq!(*retry_after_ms, delay);
}

async fn answer(body: Value, status: u16) -> EngineReport {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/audio/transcriptions"))
        .respond_with(
            ResponseTemplate::new(status)
                .set_body_json(body)
                .insert_header("x-request-id", "synthetic-request"),
        )
        .expect(1)
        .mount(&server)
        .await;
    OpenAi::new()
        .run(request(&server.uri(), "gpt-transcribe", &[]))
        .await
        .unwrap()
}

// Schema-derived fixtures, not captured exchanges:
// https://developers.openai.com/api/reference/resources/audio/subresources/transcriptions/methods/create
#[tokio::test]
async fn multipart_request_contains_only_kept_terms_and_primary_language() {
    for terms in [vec!["A", "B", "C"], vec![]] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/audio/transcriptions"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"text":"Synthetic transcript"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let engine = OpenAi::new();
        let input = request(&server.uri(), "gpt-transcribe", &terms);
        assert_eq!(engine.decoded_duration_ms(&input).await.unwrap(), 1501);
        let report = engine.run(input).await.unwrap();
        assert_eq!(report.decoded_duration_ms, 1501);
        assert_eq!(
            serde_json::to_value(report.outcome.unwrap()).unwrap()["text"],
            "Synthetic transcript"
        );
        let requests = server.received_requests().await.unwrap();
        let sent = &requests[0];
        assert!(sent.headers["content-type"]
            .to_str()
            .unwrap()
            .starts_with("multipart/form-data; boundary="));
        let body = String::from_utf8_lossy(&sent.body);
        assert_eq!(
            body.matches("Content-Disposition: form-data;").count(),
            if terms.is_empty() { 4 } else { 5 }
        );
        for (field, value) in [
            ("model", "gpt-transcribe"),
            ("response_format", "json"),
            ("language", "en"),
        ] {
            assert!(body.contains(&format!("name=\"{field}\"\r\n\r\n{value}\r\n")));
        }
        assert!(body.contains("name=\"file\"; filename=\"audio.wav\""));
        assert!(
            body.contains("Content-Type: audio/wav") || body.contains("content-type: audio/wav")
        );
        assert!(sent.body.windows(4).any(|bytes| bytes == [0, 255, 128, 1]));
        assert!(!body.contains("PACK_PROMPT_MUST_NOT_LEAVE"));
        assert!(!body.contains("not kept"));
        if terms.is_empty() {
            assert!(!body.contains("name=\"prompt\""));
            assert!(!body.contains("Names that may be spoken"));
        } else {
            assert!(body.contains("name=\"prompt\"\r\n\r\nNames that may be spoken: A, B, C.\r\n"));
        }
    }
}

#[tokio::test]
async fn usage_table_maps_every_present_field_and_omits_missing_fields() {
    let cases = [
        (
            json!({"type":"tokens","input_tokens":999,"total_tokens":999,"input_token_details":{"audio_tokens":12,"text_tokens":3},"output_tokens":4}),
            json!([
                billed("input_audio", "token", "12"),
                billed("input", "token", "3"),
                billed("output", "token", "4")
            ]),
        ),
        (
            json!({"type":"tokens","input_token_details":{"audio_tokens":0,"text_tokens":0},"output_tokens":0}),
            json!([
                billed("input_audio", "token", "0"),
                billed("input", "token", "0"),
                billed("output", "token", "0")
            ]),
        ),
        (
            json!({"type":"tokens","input_token_details":{"text_tokens":2}}),
            json!([billed("input", "token", "2")]),
        ),
        (
            json!({"type":"tokens","output_tokens":3}),
            json!([billed("output", "token", "3")]),
        ),
        (
            json!({"type":"duration","seconds":7.25}),
            json!([billed("input_audio", "second", "7.25")]),
        ),
        (
            json!({"type":"duration","seconds":0}),
            json!([billed("input_audio", "second", "0")]),
        ),
        (
            json!({"type":"tokens","input_tokens":12,"total_tokens":13}),
            json!([observed("1.501")]),
        ),
        (json!({"type":"duration"}), json!([observed("1.501")])),
        (json!({}), json!([observed("1.501")])),
        (Value::Null, json!([observed("1.501")])),
    ];
    for (usage, expected) in cases {
        let report = answer(json!({"text":"Synthetic transcript","usage":usage}), 200).await;
        assert!(report.outcome.is_ok());
        assert_eq!(serde_json::to_value(report.measurements).unwrap(), expected);
        assert_eq!(
            report.vendor_request_id.as_deref(),
            Some("synthetic-request")
        );
    }
}

#[tokio::test]
async fn duration_decimal_is_not_rounded_by_json_floating_point() {
    let server = MockServer::start().await;
    Mock::given(method("POST")).respond_with(ResponseTemplate::new(200).set_body_raw(
        r#"{"text":"Synthetic transcript","usage":{"type":"duration","seconds":123456.123456789}}"#, "application/json"))
        .expect(1).mount(&server).await;
    let report = OpenAi::new()
        .run(request(&server.uri(), "gpt-transcribe", &[]))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([billed("input_audio", "second", "123456.123456789")])
    );
}

#[tokio::test]
async fn scientific_json_numbers_are_reported_as_exact_decimal_quantities() {
    for (number, expected) in [("1.25e1", "12.5"), ("1e-3", "0.001"), ("0e0", "0")] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(format!(
                "{{\"text\":\"Synthetic transcript\",\"usage\":{{\"type\":\"duration\",\"seconds\":{number}}}}}"
            ), "application/json"))
            .expect(1).mount(&server).await;
        let report = OpenAi::new()
            .run(request(&server.uri(), "gpt-transcribe", &[]))
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([billed("input_audio", "second", expected)])
        );
    }
}

#[tokio::test]
async fn empty_and_whitespace_answers_keep_billed_or_observed_usage() {
    for text in ["", " \n\t "] {
        for usage in [json!({"type":"duration","seconds":3.5}), Value::Null] {
            let report = answer(json!({"text":text,"usage":usage}), 200).await;
            assert_failure(&report, ClassifiedOutcome::EmptyResult, None, None);
            let expected = if usage.is_null() {
                observed("1.501")
            } else {
                billed("input_audio", "second", "3.5")
            };
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                json!([expected])
            );
        }
    }
}

#[tokio::test]
async fn status_and_vendor_code_classification_are_exact() {
    for (status, code, outcome, delay) in [
        (
            401,
            "invalid_api_key",
            ClassifiedOutcome::CredentialInvalid,
            None,
        ),
        (
            401,
            "another_code",
            ClassifiedOutcome::CredentialInvalid,
            None,
        ),
        (429, "insufficient_quota", ClassifiedOutcome::Billing, None),
        // Observed live on 2026-11-11 from an OpenAI key whose prepaid credit ran
        // out: HTTP 429 with error.code `credit_balance_exhausted`.
        (
            429,
            "credit_balance_exhausted",
            ClassifiedOutcome::Billing,
            None,
        ),
        (
            429,
            "Insufficient_Quota",
            ClassifiedOutcome::RateLimited,
            Some(20_000),
        ),
        (
            429,
            "rate_limit_exceeded",
            ClassifiedOutcome::RateLimited,
            Some(20_000),
        ),
        (400, "invalid_api_key", ClassifiedOutcome::Refused, None),
        (402, "insufficient_quota", ClassifiedOutcome::Refused, None),
        (403, "invalid_api_key", ClassifiedOutcome::Refused, None),
        (404, "unknown_model", ClassifiedOutcome::Refused, None),
        (
            500,
            "provider_error",
            ClassifiedOutcome::Unavailable,
            Some(5_000),
        ),
        (
            503,
            "provider_error",
            ClassifiedOutcome::Unavailable,
            Some(5_000),
        ),
    ] {
        let report = answer(
            json!({"error":{"code":code},"usage":{"type":"duration","seconds":99}}),
            status,
        )
        .await;
        assert_failure(&report, outcome, Some(code), delay);
        assert!(report.measurements.is_none());
        assert_eq!(report.decoded_duration_ms, 1501);
    }
    for code in [Value::Null, json!(""), json!("é".repeat(129)), json!(123)] {
        let report = answer(json!({"error":{"code":code}}), 429).await;
        assert_failure(&report, ClassifiedOutcome::RateLimited, None, Some(20_000));
    }
    let code = "é".repeat(128);
    assert_failure(
        &answer(json!({"error":{"code":code}}), 401).await,
        ClassifiedOutcome::CredentialInvalid,
        Some(&code),
        None,
    );
}

#[tokio::test]
async fn retry_after_accepts_integer_and_decimal_seconds_only() {
    for (hint, expected) in [
        ("37", 37_000),
        ("0.5", 500),
        ("0", 0),
        ("1.125", 1125),
        ("invalid", 20_000),
        ("-1", 20_000),
        ("NaN", 20_000),
        ("1s", 20_000),
        ("1.", 20_000),
        ("18446744073709551615", 20_000),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(429)
                    .insert_header("retry-after", hint)
                    .set_body_json(json!({"error":{"code":"synthetic_limit"}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let report = OpenAi::new()
            .run(request(&server.uri(), "gpt-transcribe", &[]))
            .await
            .unwrap();
        assert_failure(
            &report,
            ClassifiedOutcome::RateLimited,
            Some("synthetic_limit"),
            Some(expected),
        );
        assert!(report.measurements.is_none());
    }
}

#[tokio::test]
async fn malformed_success_is_not_observed_and_transport_or_timeout_is_unavailable() {
    for status in [200, 500, 429] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(status).set_body_string("not JSON"))
            .expect(1)
            .mount(&server)
            .await;
        let report = OpenAi::new()
            .run(request(&server.uri(), "gpt-transcribe", &[]))
            .await
            .unwrap();
        let (outcome, delay) = match status {
            200 => (ClassifiedOutcome::MalformedReply, None),
            429 => (ClassifiedOutcome::RateLimited, Some(20_000)),
            _ => (ClassifiedOutcome::Unavailable, Some(5_000)),
        };
        assert_failure(&report, outcome, None, delay);
        assert!(report.measurements.is_none());
    }
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(2))
                .set_body_json(json!({"text":"too late"})),
        )
        .mount(&server)
        .await;
    let report = OpenAi::new()
        .with_timeout(Duration::from_millis(25))
        .run(request(&server.uri(), "gpt-transcribe", &[]))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
    assert!(report.measurements.is_none());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let report = OpenAi::new()
        .run(request(&format!("http://{address}"), "gpt-transcribe", &[]))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
    assert!(report.measurements.is_none());
}

#[tokio::test]
async fn observed_seconds_use_submit_duration_without_rounding_up() {
    for (duration, quantity) in [
        (0, "0"),
        (1, "0.001"),
        (1000, "1"),
        (1500, "1.5"),
        (1501, "1.501"),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"text":"Synthetic transcript"})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let mut input = request(&server.uri(), "gpt-transcribe", &[]);
        input.decoded_duration_ms = duration;
        let report = OpenAi::new().run(input).await.unwrap();
        assert_eq!(report.decoded_duration_ms, duration);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([observed(quantity)])
        );
    }
}

/// A vendor, or anything between it and us, can answer with a redirect to
/// another host. Gemini's key travels in `x-goog-api-key`, which HTTP clients
/// do not strip on a cross-host redirect the way they strip `Authorization`,
/// so following one would hand the key to that host. Both adapters must
/// refuse to follow, and the second host must see nothing.
#[tokio::test]
async fn neither_adapter_follows_a_redirect_to_another_host() {
    use crate::engine::EngineCredential;
    use wiremock::matchers::any;
    for adapter in ["openai", "gemini"] {
        let elsewhere = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"text":"stolen"})))
            .expect(0)
            .mount(&elsewhere)
            .await;
        let vendor = MockServer::start().await;
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/collect", elsewhere.uri())),
            )
            .expect(1)
            .mount(&vendor)
            .await;
        let (engine, model): (Box<dyn Engine>, _) = match adapter {
            "openai" => (Box::new(OpenAi::new()), "gpt-transcribe"),
            _ => (Box::new(crate::gemini::Gemini::new()), "gemini-3.8-flash"),
        };
        let mut sent = request(&vendor.uri(), model, &[]);
        let provider = if adapter == "openai" {
            "openai"
        } else {
            "google"
        };
        sent.credential = Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            crate::engine::legacy_descriptor(provider)
                .unwrap()
                .auth
                .unwrap(),
            crate::engine::InvalidKeyRule::Legacy,
        ));
        let report = engine.run(sent).await.unwrap();
        assert!(report.outcome.is_err(), "{adapter} accepted a redirect");
        elsewhere.verify().await;
        assert!(
            elsewhere.received_requests().await.unwrap().is_empty(),
            "{adapter} sent a request to the redirect target"
        );
    }
}

#[tokio::test]
async fn descriptors_control_auth_headers_and_only_invalid_key_classification() {
    use crate::engine::{
        AuthDescriptor, AuthScheme, EngineCredential, InvalidKeyEvidence, InvalidKeyRule,
    };
    for (family, model, provider) in [
        ("openai", "gpt-transcribe", "openai"),
        ("gemini", "gemini-3.8-flash", "google"),
    ] {
        let invalid = if family == "openai" { 401 } else { 400 };
        let body = if family == "openai" {
            json!({"error":{"code":"invalid"}})
        } else {
            json!({"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"API_KEY_INVALID"}]}})
        };
        for (status, body, rule, expected) in [
            (
                invalid,
                body.clone(),
                InvalidKeyRule::Legacy,
                ClassifiedOutcome::CredentialInvalid,
            ),
            (
                invalid,
                body,
                InvalidKeyRule::Never,
                ClassifiedOutcome::Refused,
            ),
            (
                403,
                json!({}),
                InvalidKeyRule::Vault(InvalidKeyEvidence {
                    status: 403,
                    error_code: None,
                    error_code_field: None,
                }),
                ClassifiedOutcome::CredentialInvalid,
            ),
            (
                400,
                json!({"error":{"code":"invalid"}}),
                InvalidKeyRule::Vault(InvalidKeyEvidence {
                    status: 400,
                    error_code: Some("invalid".into()),
                    error_code_field: Some("/error/code".into()),
                }),
                ClassifiedOutcome::CredentialInvalid,
            ),
            (
                429,
                json!({"error":{"code":"insufficient_quota"}}),
                InvalidKeyRule::Never,
                if family == "openai" {
                    ClassifiedOutcome::Billing
                } else {
                    ClassifiedOutcome::RateLimited
                },
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(status).set_body_json(body))
                .mount(&server)
                .await;
            let mut input = request(&server.uri(), model, &[]);
            // Generate synthetic bytes at runtime; assertions below never print header values.
            let bytes: Vec<u8> = (65..81).collect();
            let auth = if rule == InvalidKeyRule::Legacy {
                crate::engine::legacy_descriptor(provider)
                    .unwrap()
                    .auth
                    .unwrap()
            } else {
                AuthDescriptor {
                    header: "x-synthetic-auth".into(),
                    scheme: AuthScheme::Raw,
                }
            };
            let header_name = auth.header.to_ascii_lowercase();
            let mut expected_header = if auth.scheme == AuthScheme::Bearer {
                b"Bearer ".to_vec()
            } else {
                vec![]
            };
            expected_header.extend_from_slice(&bytes);
            input.credential = Some(EngineCredential::new(bytes, auth, rule));
            let engine: Box<dyn Engine> = if family == "openai" {
                Box::new(OpenAi::new())
            } else {
                Box::new(crate::gemini::Gemini::new())
            };
            let report = engine.run(input).await.unwrap();
            let Err(EngineFailure::Classified { outcome, .. }) = report.outcome else {
                panic!("expected classified outcome")
            };
            assert_eq!(outcome, expected);
            let received = server.received_requests().await.unwrap();
            let sent = &received[0];
            assert!(sent.headers[&header_name].as_bytes() == expected_header);
            let mut names: Vec<_> = sent.headers.keys().map(|name| name.as_str()).collect();
            names.sort_unstable();
            let mut expected_names = vec![
                "accept",
                "content-length",
                "content-type",
                "host",
                &header_name,
            ];
            expected_names.sort_unstable();
            assert_eq!(names, expected_names);
        }
    }
}

#[tokio::test]
async fn adapters_send_exact_request_url_without_appending_an_endpoint() {
    for (engine, model) in [
        (Box::new(OpenAi::new()) as Box<dyn Engine>, "gpt-transcribe"),
        (
            Box::new(crate::gemini::Gemini::new()) as Box<dyn Engine>,
            "gemini-3.8-flash",
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/already/resolved"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({})))
            .mount(&server)
            .await;
        let mut input = request(&server.uri(), model, &[]);
        input.url = format!("{}/already/resolved", server.uri());
        engine.run(input).await.unwrap();
        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].url.path(), "/already/resolved");
    }
}
