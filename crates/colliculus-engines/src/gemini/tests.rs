use super::*;
use crate::{
    engine::ClassifiedOutcome,
    openai::tests::{assert_failure, billed, observed, request},
};
use cortexkit_role_media::bias::BiasTerm;
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

fn body(text: &str, usage: Value) -> Value {
    json!({"candidates":[{"content":{"role":"model","parts":[{"text":text}]},"finishReason":"STOP"}],"usageMetadata":usage})
}

fn error(code: Value, delay: Option<&str>) -> Value {
    let mut details = vec![
        json!({"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":code,"domain":"generativelanguage.googleapis.com"}),
    ];
    if let Some(delay) = delay {
        details
            .push(json!({"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":delay}));
    }
    json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Synthetic provider error","details":details}})
}

async fn answer(body: Value, status: u16) -> EngineReport {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1beta/models/gemini-4-hydrogen:generateContent"))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    Gemini::new()
        .run(request(&server.uri(), "gemini-4-hydrogen", &[]))
        .await
        .unwrap()
}

// Synthetic fixtures follow GenerateContentResponse/Content/Part/UsageMetadata:
// https://ai.google.dev/api/generate-content
// Error details follow Google's API error design and google.rpc RetryInfo's ProtoJSON shape:
// https://cloud.google.com/apis/design/errors and https://protobuf.dev/programming-guides/json/
#[tokio::test]
async fn inline_audio_request_uses_low_thinking_and_only_kept_bias() {
    for terms in [vec!["A", "B", "C"], vec![]] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1beta/models/gemini-4-hydrogen:generateContent"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(body("Synthetic transcript", Value::Null)),
            )
            .expect(1)
            .mount(&server)
            .await;
        let engine = Gemini::new();
        let input = request(&server.uri(), "gemini-4-hydrogen", &terms);
        assert_eq!(engine.decoded_duration_ms(&input).await.unwrap(), 1501);
        let report = engine.run(input).await.unwrap();
        assert_eq!(report.decoded_duration_ms, 1501);
        assert_eq!(
            serde_json::to_value(report.outcome.unwrap()).unwrap()["text"],
            "Synthetic transcript"
        );
        let requests = server.received_requests().await.unwrap();
        let sent = &requests[0];
        let value: Value = serde_json::from_slice(&sent.body).unwrap();
        let instruction = if terms.is_empty() {
            "Transcribe the audio. Return only the transcript, without commentary.\nLanguage: en."
        } else {
            "Transcribe the audio. Return only the transcript, without commentary.\nLanguage: en.\nNames that may be spoken: A, B, C."
        };
        assert_eq!(
            value,
            json!({
                "contents":[{"role":"user","parts":[{"text":instruction},{"inlineData":{"mimeType":"audio/wav","data":"AP+AAQ=="}}]}],
                "generationConfig":{"thinkingConfig":{"thinkingLevel":"low"}}
            })
        );
        assert_eq!(value["contents"][0]["role"], "user");
        let parts = &value["contents"][0]["parts"];
        assert_eq!(parts[1]["inlineData"]["mimeType"], "audio/wav");
        assert_eq!(
            STANDARD
                .decode(parts[1]["inlineData"]["data"].as_str().unwrap())
                .unwrap(),
            [0, 255, 128, 1]
        );
        let instruction = parts[0]["text"].as_str().unwrap();
        assert!(instruction.lines().any(|line| line == "Language: en."));
        assert_eq!(
            value["generationConfig"],
            json!({"thinkingConfig":{"thinkingLevel":"low"}})
        );
        let serialized = String::from_utf8_lossy(&sent.body);
        assert!(!serialized.contains("PACK_PROMPT_MUST_NOT_LEAVE"));
        assert!(!serialized.contains("not kept"));
        if terms.is_empty() {
            assert!(!serialized.contains("Names that may be spoken"));
        } else {
            assert_eq!(
                instruction
                    .lines()
                    .filter(|line| *line == "Names that may be spoken: A, B, C.")
                    .count(),
                1
            );
        }
    }
}

#[tokio::test]
async fn maximum_audio_and_one_hundred_maximum_terms_fit_twenty_megabytes() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(body("Synthetic transcript", Value::Null)),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut input = request(&server.uri(), "gemini-4-hydrogen", &[]);
    input.media = vec![0; 14_680_064];
    // Four-byte characters exercise JSON byte size, not merely an ASCII character count.
    input.terms = (0..100)
        .map(|_| BiasTerm::new("🦀".repeat(256), 1.0))
        .collect();
    Gemini::new().run(input).await.unwrap().outcome.unwrap();
    let requests = server.received_requests().await.unwrap();
    let bytes = &requests[0].body;
    assert!(bytes.len() <= 20_000_000, "{} bytes", bytes.len());
    let value: Value = serde_json::from_slice(bytes).unwrap();
    let audio = value["contents"][0]["parts"][1]["inlineData"]["data"]
        .as_str()
        .unwrap();
    assert_eq!(STANDARD.decode(audio).unwrap().len(), 14_680_064);
    assert_eq!(
        value["contents"][0]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .matches(&"🦀".repeat(256))
            .count(),
        100
    );
}

#[tokio::test]
async fn usage_table_sums_repeated_modalities_and_thinking_without_inventing_zeros() {
    let cases = [
        (
            json!({"promptTokensDetails":[{"modality":"AUDIO","tokenCount":7},{"modality":"TEXT","tokenCount":2},{"modality":"AUDIO","tokenCount":5},{"modality":"TEXT","tokenCount":3},{"modality":"IMAGE","tokenCount":99}],"candidatesTokenCount":4,"thoughtsTokenCount":6,"totalTokenCount":999,"promptTokenCount":999}),
            json!([
                billed("input_audio", "token", "12"),
                billed("input", "token", "5"),
                billed("output", "token", "10")
            ]),
        ),
        (
            json!({"promptTokensDetails":[{"modality":"AUDIO","tokenCount":0},{"modality":"TEXT","tokenCount":0}],"candidatesTokenCount":0,"thoughtsTokenCount":0}),
            json!([
                billed("input_audio", "token", "0"),
                billed("input", "token", "0"),
                billed("output", "token", "0")
            ]),
        ),
        (
            json!({"promptTokensDetails":[{"modality":"AUDIO","tokenCount":7}]}),
            json!([billed("input_audio", "token", "7")]),
        ),
        (
            json!({"promptTokensDetails":[{"modality":"TEXT","tokenCount":0}]}),
            json!([billed("input", "token", "0")]),
        ),
        (
            json!({"candidatesTokenCount":4}),
            json!([billed("output", "token", "4")]),
        ),
        (
            json!({"thoughtsTokenCount":6}),
            json!([billed("output", "token", "6")]),
        ),
        (
            json!({"thoughtsTokenCount":0}),
            json!([billed("output", "token", "0")]),
        ),
        (
            json!({"promptTokenCount":99,"totalTokenCount":100}),
            json!([observed("1.501")]),
        ),
        (
            json!({"promptTokensDetails":[{"modality":"AUDIO"},{"modality":"IMAGE","tokenCount":1}]}),
            json!([observed("1.501")]),
        ),
        (json!({}), json!([observed("1.501")])),
        (Value::Null, json!([observed("1.501")])),
    ];
    for (usage, expected) in cases {
        let report = answer(body("Synthetic transcript", usage), 200).await;
        assert!(report.outcome.is_ok());
        assert_eq!(serde_json::to_value(report.measurements).unwrap(), expected);
    }
    let mut reply = body("Synthetic transcript", Value::Null);
    reply.as_object_mut().unwrap().remove("usageMetadata");
    let report = answer(reply, 200).await;
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([observed("1.501")])
    );
}

#[tokio::test]
async fn empty_and_whitespace_answers_keep_usage_even_with_thought_parts() {
    for text in ["", " \n\t "] {
        for usage in [
            json!({"candidatesTokenCount":3,"thoughtsTokenCount":2}),
            Value::Null,
        ] {
            let mut reply = body(text, usage.clone());
            reply["candidates"][0]["content"]["parts"]
                .as_array_mut()
                .unwrap()
                .insert(0, json!({"thought":true,"text":"Not a transcript"}));
            let report = answer(reply, 200).await;
            assert_failure(&report, ClassifiedOutcome::EmptyResult, None, None);
            let expected = if usage.is_null() {
                observed("1.501")
            } else {
                billed("output", "token", "5")
            };
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                json!([expected])
            );
        }
    }
}

#[tokio::test]
async fn status_and_error_info_reason_are_classified_without_guessing_billing() {
    for (status, code, outcome, delay) in [
        (
            400,
            "API_KEY_INVALID",
            ClassifiedOutcome::CredentialInvalid,
            None,
        ),
        (400, "api_key_invalid", ClassifiedOutcome::Refused, None),
        (400, "OTHER_REASON", ClassifiedOutcome::Refused, None),
        (401, "API_KEY_INVALID", ClassifiedOutcome::Refused, None),
        (402, "BILLING_DISABLED", ClassifiedOutcome::Refused, None),
        (403, "API_KEY_INVALID", ClassifiedOutcome::Refused, None),
        (404, "NOT_FOUND", ClassifiedOutcome::Refused, None),
        (
            429,
            "insufficient_quota",
            ClassifiedOutcome::RateLimited,
            Some(20_000),
        ),
        (
            429,
            "RESOURCE_EXHAUSTED",
            ClassifiedOutcome::RateLimited,
            Some(20_000),
        ),
        (500, "INTERNAL", ClassifiedOutcome::Unavailable, Some(5_000)),
        (
            503,
            "UNAVAILABLE",
            ClassifiedOutcome::Unavailable,
            Some(5_000),
        ),
    ] {
        let mut reply = error(json!(code), None);
        reply["usageMetadata"] = json!({"candidatesTokenCount":99});
        let report = answer(reply, status).await;
        assert_failure(&report, outcome, Some(code), delay);
        assert!(report.measurements.is_none());
        assert_eq!(report.decoded_duration_ms, 1501);
    }
    for code in [Value::Null, json!(""), json!("é".repeat(129)), json!(123)] {
        let report = answer(error(code, None), 429).await;
        assert_failure(&report, ClassifiedOutcome::RateLimited, None, Some(20_000));
    }
    let code = "é".repeat(128);
    assert_failure(
        &answer(error(json!(code), None), 429).await,
        ClassifiedOutcome::RateLimited,
        Some(&code),
        Some(20_000),
    );
    let report = answer(
        json!({"error":{"code":403,"status":"PERMISSION_DENIED"}}),
        403,
    )
    .await;
    assert_failure(
        &report,
        ClassifiedOutcome::Refused,
        Some("PERMISSION_DENIED"),
        None,
    );
}

#[tokio::test]
async fn retry_info_duration_is_the_only_retry_hint() {
    for (hint, expected) in [
        ("37s", 37_000),
        ("0.5s", 500),
        ("0s", 0),
        ("1.125s", 1125),
        ("37", 20_000),
        ("-1s", 20_000),
        ("NaNs", 20_000),
        ("1.s", 20_000),
        ("18446744073709551615s", 20_000),
    ] {
        let report = answer(error(json!("SYNTHETIC_LIMIT"), Some(hint)), 429).await;
        assert_failure(
            &report,
            ClassifiedOutcome::RateLimited,
            Some("SYNTHETIC_LIMIT"),
            Some(expected),
        );
        assert!(report.measurements.is_none());
    }
    let report = answer(json!({"error":{"status":"RESOURCE_EXHAUSTED","details":[{"@type":"example.test/NotRetryInfo","retryDelay":"37s"}]}}),429).await;
    assert_failure(
        &report,
        ClassifiedOutcome::RateLimited,
        Some("RESOURCE_EXHAUSTED"),
        Some(20_000),
    );
}

#[tokio::test]
async fn malformed_success_transport_failure_and_timeout_return_no_usage() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("not JSON"))
        .expect(1)
        .mount(&server)
        .await;
    let report = Gemini::new()
        .run(request(&server.uri(), "gemini-4-hydrogen", &[]))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::MalformedReply, None, None);
    assert!(report.measurements.is_none());
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(2))
                .set_body_json(body("Too late", Value::Null)),
        )
        .mount(&server)
        .await;
    let report = Gemini::new()
        .with_timeout(Duration::from_millis(25))
        .run(request(&server.uri(), "gemini-4-hydrogen", &[]))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
    assert!(report.measurements.is_none());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let report = Gemini::new()
        .run(request(
            &format!("http://{address}"),
            "gemini-4-hydrogen",
            &[],
        ))
        .await
        .unwrap();
    assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
    assert!(report.measurements.is_none());
}

#[tokio::test]
async fn text_parts_concatenate_and_response_id_is_retained() {
    let report = answer(
        json!({"responseId":"synthetic-response","candidates":[{"content":{"parts":[
            {"text":"Synthetic "},{"thought":true,"text":"hidden"},{"text":"transcript"}
        ]}}]}),
        200,
    )
    .await;
    assert_eq!(
        report.vendor_request_id.as_deref(),
        Some("synthetic-response")
    );
    assert_eq!(
        serde_json::to_value(report.outcome.unwrap()).unwrap()["text"],
        "Synthetic transcript"
    );
}

#[tokio::test]
async fn a_reply_without_text_keeps_the_reason_and_the_billed_input() {
    let usage = json!({"promptTokenCount":148,"promptTokensDetails":[
        {"modality":"AUDIO","tokenCount":129},{"modality":"TEXT","tokenCount":19}]});
    let cases = [
        // A normal stop with no parts produced nothing: an empty result.
        (
            json!({"candidates":[{"content":{"role":"model"},"finishReason":"STOP"}],"usageMetadata":usage}),
            ClassifiedOutcome::EmptyResult,
            None,
        ),
        // An abnormal finish is the vendor declining to answer.
        (
            json!({"candidates":[{"finishReason":"RECITATION"}],"usageMetadata":usage}),
            ClassifiedOutcome::Refused,
            Some("RECITATION"),
        ),
        // A blocked prompt has no candidates at all.
        (
            json!({"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"},"usageMetadata":usage}),
            ClassifiedOutcome::Refused,
            Some("PROHIBITED_CONTENT"),
        ),
        // With no stated reason, the reply is classified as malformed.
        (
            json!({"usageMetadata":usage}),
            ClassifiedOutcome::MalformedReply,
            None,
        ),
    ];
    for (reply, outcome, code) in cases {
        let report = answer(reply, 200).await;
        assert_failure(&report, outcome, code, None);
        assert_eq!(
            serde_json::to_value(report.measurements.unwrap()).unwrap(),
            json!([
                billed("input_audio", "token", "129"),
                billed("input", "token", "19")
            ])
        );
    }
}
