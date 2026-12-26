use super::*;
use crate::{
    engine::{EngineCredential, InvalidKeyRule},
    openai::tests::{assert_failure, billed, observed},
};
use cortexkit_role_media::{
    bias::{Bias, BiasTerm},
    describe::Kind,
    jobs::{JobOutput, SubmitRequest, TranscribeInput},
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

fn request(base: &str, terms: &[&str]) -> EngineRequest {
    let row = crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == "gemini-3.5-transcribe")
        .expect("dedicated transcription engine is compiled");
    let media = vec![0, 255, 128, 1];
    let input = TranscribeInput::new(common::inline_media("audio/wav", &media))
        .with_language("en-GB".into())
        .with_bias(
            Bias::new(vec![BiasTerm::new("not kept".into(), 0.1)])
                .with_prompt("PACK_PROMPT_MUST_NOT_LEAVE".into()),
        );
    EngineRequest {
        url: crate::rows::request_url(base, &row),
        request: SubmitRequest::new(
            "synthetic-audio-job".into(),
            Kind::Transcribe,
            JobInput::Transcribe(input),
            row.engine.model,
        ),
        media,
        terms: terms
            .iter()
            .map(|term| BiasTerm::new((*term).into(), 1.0))
            .collect(),
        credential: Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            crate::engine::legacy_descriptor("google")
                .unwrap()
                .auth
                .unwrap(),
            InvalidKeyRule::Legacy,
        )),
        decoded_duration_ms: 1501,
        vendor_job: None,
    }
}

// REST uses model_output steps and lowercase usage modalities, not the SDK's
// output_text accessor or generateContent's usageMetadata:
// https://ai.google.dev/api/interactions-api/create-interaction
// https://ai.google.dev/gemini-api/docs/transcribe#parsing-output
fn completed() -> Value {
    json!({
        "id":"synthetic-interaction", "object":"interaction", "status":"completed",
        "model":"gemini-3.5-transcribe",
        "steps":[{"type":"model_output", "content":[
            {"type":"text", "text":"A synthetic transcript."}
        ]}],
        "usage":{
            "input_tokens_by_modality":[
                {"modality":"audio", "tokens":315},
                {"modality":"text", "tokens":7}
            ],
            "total_cached_tokens":0, "total_input_tokens":322,
            "total_output_tokens":20, "total_thought_tokens":0,
            "total_tokens":342, "total_tool_use_tokens":0
        }
    })
}

async fn answer(body: Value, status: u16) -> EngineReport {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1beta/interactions"))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    GeminiInteractions::new()
        .run(request(&format!("{}/v1beta", server.uri()), &[]))
        .await
        .unwrap()
}

fn observed_text(quantity: &str) -> Value {
    json!({"role":"input", "unit":"token", "quantity":quantity,
        "measure":"observed", "source":"vendor_reply"})
}

#[tokio::test]
async fn biased_and_unbiased_requests_use_inline_audio_and_vocabulary_only() {
    for terms in [vec!["Acme", "Zürich"], vec![]] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/prefix/v1beta/interactions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(completed()))
            .expect(1)
            .mount(&server)
            .await;
        let report = GeminiInteractions::new()
            .run(request(&format!("{}/prefix/v1beta", server.uri()), &terms))
            .await
            .unwrap();
        assert!(report.outcome.is_ok());
        let requests = server.received_requests().await.unwrap();
        let sent = &requests[0];
        assert!(sent.url.query().is_none());
        assert!(sent
            .headers
            .get("x-goog-api-key")
            .is_some_and(|header| { header.as_bytes() == (65..81).collect::<Vec<_>>() }));
        let mut config = json!({"mode":{"type":"verbatim"}, "language_codes":["en-GB"]});
        if !terms.is_empty() {
            config["custom_vocabulary"] = json!(terms);
        }
        let value: Value = serde_json::from_slice(&sent.body).unwrap();
        assert_eq!(
            value,
            json!({
                "model":"models/gemini-3.5-transcribe",
                "input":[{"type":"audio", "mime_type":"audio/wav", "data":"AP+AAQ=="}],
                "generation_config":{"transcription_config":config}
            })
        );
        let serialized = String::from_utf8_lossy(&sent.body);
        assert!(!serialized.contains("not kept"));
        assert!(!serialized.contains("PACK_PROMPT_MUST_NOT_LEAVE"));
        let synthetic = String::from_utf8((65..81).collect()).unwrap();
        assert!(!serialized.contains(&synthetic));
        assert!(!sent.url.as_str().contains(&synthetic));
        assert!(!sent.headers.contains_key("authorization"));
    }
}

#[tokio::test]
async fn documented_reply_maps_audio_text_and_output_tokens_exactly() {
    let mut body = completed();
    // Aggregate and thought counts must not replace or augment the independently
    // reported audio, text and output quantities.
    body["usage"]["total_input_tokens"] = json!(999);
    body["usage"]["total_thought_tokens"] = json!(22);
    let report = answer(body, 200).await;
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([
            billed("input_audio", "token", "315"),
            observed_text("7"),
            billed("output", "token", "20")
        ])
    );
    let JobOutput::Transcribe(output) = report.outcome.unwrap() else {
        panic!("expected transcript")
    };
    assert_eq!(output.text, "A synthetic transcript.");
    assert!(output.words.is_empty());
    assert!(!output.no_speech);
    assert_eq!(
        report.vendor_request_id.as_deref(),
        Some("synthetic-interaction")
    );
    assert_eq!(report.decoded_duration_ms, 1501);
}

#[tokio::test]
async fn usage_omissions_are_not_estimated_and_large_counts_stay_exact() {
    for (usage, expected) in [
        (Value::Null, json!([observed("1.501")])),
        (
            json!({"total_input_tokens":999}),
            json!([observed("1.501")]),
        ),
        (
            json!({"input_tokens_by_modality":[
            {"modality":"audio","tokens":9007199254740993_u64},
            {"modality":"audio","tokens":2},
            {"modality":"text","tokens":0}
        ], "total_output_tokens":0}),
            json!([
                billed("input_audio", "token", "9007199254740995"),
                observed_text("0"),
                billed("output", "token", "0")
            ]),
        ),
    ] {
        let mut body = completed();
        body["usage"] = usage;
        let report = answer(body, 200).await;
        assert!(report.outcome.is_ok());
        assert_eq!(serde_json::to_value(report.measurements).unwrap(), expected);
    }
}

#[tokio::test]
async fn unsupported_mime_and_exceeded_limits_never_send() {
    let server = MockServer::start().await;
    for case in ["mime", "bytes", "duration"] {
        let mut input = request(&server.uri(), &[]);
        match case {
            "mime" => {
                let JobInput::Transcribe(audio) = &mut input.request.input else {
                    unreachable!()
                };
                audio.audio.mime = "audio/mp4".into();
            }
            "bytes" => input.media = vec![0; 73_400_321],
            "duration" => input.decoded_duration_ms = 3_600_001,
            _ => unreachable!(),
        }
        let refusal = GeminiInteractions::new().run(input).await.unwrap_err();
        assert_eq!(
            refusal.code,
            if case == "mime" {
                "invalid_params"
            } else {
                "input_too_large"
            }
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn declared_formats_and_maximum_payload_fit_documented_inline_limit() {
    let mut input = request("http://127.0.0.1:1", &[]);
    for mime in [
        "audio/wav",
        "audio/mp3",
        "audio/aiff",
        "audio/aac",
        "audio/ogg",
        "audio/flac",
        "audio/mpeg",
        "audio/m4a",
        "audio/l16",
        "audio/opus",
        "audio/webm",
    ] {
        let JobInput::Transcribe(audio) = &mut input.request.input else {
            unreachable!()
        };
        audio.audio.mime = mime.into();
        audio.language = None;
        let body =
            serde_json::to_value(GeminiInteractions::transcribe_body(&input).unwrap()).unwrap();
        assert_eq!(body["input"][0]["mime_type"], mime);
        assert!(body["generation_config"]["transcription_config"]
            .get("language_codes")
            .is_none());
    }
    input.media = vec![0; 73_400_320];
    input.decoded_duration_ms = 3_600_000;
    // Control characters take six JSON bytes each, worse than UTF-8 text.
    input.terms = (0..1000)
        .map(|_| BiasTerm::new("\u{0001}".repeat(256), 1.0))
        .collect();
    let body = GeminiInteractions::transcribe_body(&input).unwrap();
    assert!(serde_json::to_vec(&body).unwrap().len() < 100_000_000);
    assert_eq!(
        body.generation_config["transcription_config"]["custom_vocabulary"]
            .as_array()
            .unwrap()
            .len(),
        1000
    );
}

#[tokio::test]
async fn google_errors_keep_shared_classification_for_transcription() {
    for (status, body, outcome, code, retry) in [
        (
            400,
            json!({"error":{"status":"INVALID_ARGUMENT", "details":[{
                "@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":"API_KEY_INVALID"
            }]}}),
            common::Outcome::CredentialInvalid,
            "API_KEY_INVALID",
            None,
        ),
        (
            403,
            json!({"error":{"status":"PERMISSION_DENIED", "details":[{
                "@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":"BILLING_DISABLED"
            }]}}),
            common::Outcome::Refused,
            "BILLING_DISABLED",
            None,
        ),
        (
            429,
            json!({"error":{"status":"RESOURCE_EXHAUSTED"}}),
            common::Outcome::RateLimited,
            "RESOURCE_EXHAUSTED",
            Some(20_000),
        ),
    ] {
        assert_failure(&answer(body, status).await, outcome, Some(code), retry);
    }
}

#[tokio::test]
async fn incomplete_and_empty_replies_preserve_reported_usage() {
    for (status, steps, outcome) in [
        ("incomplete", json!([]), common::Outcome::Refused),
        ("completed", json!([]), common::Outcome::EmptyResult),
        ("completed", Value::Null, common::Outcome::MalformedReply),
    ] {
        let mut body = completed();
        body["status"] = json!(status);
        body["steps"] = steps;
        let report = answer(body, 200).await;
        assert_eq!(report.measurements.as_ref().unwrap().len(), 3);
        assert_failure(
            &report,
            outcome,
            (status == "incomplete").then_some(status),
            None,
        );
    }
}

#[test]
fn language_hints_send_only_documented_codes() {
    // Exact codes pass through in their documented spelling.
    assert_eq!(super::hint("en-gb"), Some("en-GB"));
    assert_eq!(super::hint("yue-Hant-HK"), Some("yue-Hant-HK"));
    // A bare language with one documented code gets that code.
    assert_eq!(super::hint("tr"), Some("tr-TR"));
    assert_eq!(super::hint("de"), Some("de-DE"));
    // A bare language with several regional codes, or an undocumented region,
    // sends no hint, so the model detects the language instead of a guess.
    assert_eq!(super::hint("en"), None);
    assert_eq!(super::hint("pt"), None);
    assert_eq!(super::hint("en-AU"), None);
    assert_eq!(super::hint("xx"), None);
}

#[test]
fn every_declared_language_has_a_documented_code() {
    let row = crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == "gemini-3.5-transcribe")
        .unwrap();
    let languages = row.engine.languages.clone().unwrap();
    assert!(languages.contains(&"en".to_owned()));
    for language in languages {
        assert!(
            super::LANGUAGE_CODES
                .iter()
                .any(|code| code.split('-').next() == Some(language.as_str())),
            "{language} has no documented code"
        );
    }
}
