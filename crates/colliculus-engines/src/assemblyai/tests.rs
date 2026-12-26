use super::*;
use crate::{
    batch_transcription::test_fixtures as fixture,
    engine::{polled::tests::Provider, AuthScheme, InvalidKeyEvidence, InvalidKeyRule},
};
use cortexkit_role_media::{
    bias::{BiasApplied, BiasLimit, BiasUnit},
    jobs::JobOutput,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, Request, ResponseTemplate,
};

const US: &str = "https://api.assemblyai.com/v2";
const EU: &str = "https://api.eu.assemblyai.com/v2";
const UPLOAD: &str = "/v2/upload";
const SUBMIT: &str = "/v2/transcript";
const POLL: &str = "/v2/transcript/transcript-fixture";
const UPLOADED: &str = "https://cdn.assemblyai.com/upload/audio-fixture";

fn row() -> crate::rows::EngineRow {
    fixture::row("assemblyai", "assemblyai-stt-3-7")
}

fn request(base: &str, rule: InvalidKeyRule, terms: &[&str]) -> EngineRequest {
    fixture::request(
        &row(),
        base,
        &["api.assemblyai.com", "api.eu.assemblyai.com"],
        AuthScheme::Raw,
        rule,
        "en-GB",
        terms,
    )
}

fn adapter(server: &MockServer) -> AssemblyAi {
    let mut adapter = AssemblyAi::new().with_timeout(Duration::from_secs(2));
    adapter.api.mock_origin = Some(Url::parse(&server.uri()).unwrap());
    adapter.api.poll_interval = Duration::ZERO;
    adapter
}

fn completed() -> Value {
    json!({
        "id":"transcript-fixture", "status":"completed", "text":"Hi, Juniper.",
        "audio_duration":12, "words":[], "speech_model_used":"assemblyai-stt-3-7",
    })
}

async fn upload(server: &MockServer, url: &str) {
    fixture::mock_reply(server, "POST", UPLOAD, 200, json!({"upload_url":url})).await;
}

async fn submit(server: &MockServer, id: &str) {
    fixture::mock_reply(
        server,
        "POST",
        SUBMIT,
        200,
        json!({"id":id,"status":"queued"}),
    )
    .await;
}

#[test]
fn row_uses_catalog_base_and_declares_languages_and_phrase_bias() {
    let row = row();
    assert_eq!(row.family, Family::Assemblyai);
    assert_eq!(
        row.rate_keys,
        [
            "rate.input_audio.per_second.keyterms.off",
            "rate.input_audio.per_second.keyterms.on"
        ]
    );
    assert_eq!(
        row.engine.bias_limit,
        Some(BiasLimit::new(BiasUnit::Phrase, 1000))
    );
    assert_eq!(row.engine.max_duration_ms, Some(36_000_000));
    let languages = row.engine.languages.as_ref().unwrap();
    for language in ["en-GB", "yue", "nn", "xh"] {
        assert!(languages.iter().any(|entry| entry == language));
    }
    let terms = vec![BiasTerm::new("Juniper".into(), 1.0); 1001];
    assert_eq!(keyterms(&terms).len(), 1000);
}

#[tokio::test]
async fn upload_submit_and_poll_with_exact_vocabulary_and_pricing_selector() {
    for (base, terms, expected_terms, bias, selector) in [
        (
            US,
            &[
                "Juniper",
                "one two three four five six",
                "too many words to send in this phrase",
                "Birch",
            ][..],
            Some(json!(["Juniper", "one two three four five six"])),
            Some(BiasApplied::new(2, 2, false)),
            "on",
        ),
        (EU, &[][..], None, None, "off"),
    ] {
        let server = MockServer::start().await;
        upload(&server, UPLOADED).await;
        submit(&server, "transcript-fixture").await;
        let polls = AtomicUsize::new(0);
        Mock::given(method("GET"))
            .and(path(POLL))
            .respond_with(move |_: &Request| {
                let body = match polls.fetch_add(1, Ordering::SeqCst) {
                    0 => json!({"id":"transcript-fixture", "status":"queued"}),
                    1 => json!({"id":"transcript-fixture", "status":"processing"}),
                    _ => completed(),
                };
                ResponseTemplate::new(200).set_body_json(body)
            })
            .mount(&server)
            .await;
        let adapter = adapter(&server);
        let cancel = crate::engine::CancelSlot::default();
        let request = request(base, InvalidKeyRule::Never, terms);
        let selectors = price_selectors(row().family, &request.request.input, &request.terms);
        let report = adapter.run_with_cancel(request, &cancel).await.unwrap();
        assert!(cancel.take().is_none());
        fixture::assert_usage(&report, "keyterms", selector);
        assert_eq!(report.selectors, selectors);
        let JobOutput::Transcribe(output) = report.outcome.unwrap() else {
            panic!("expected transcript")
        };
        assert_eq!(output.text, "Hi, Juniper.");
        assert_eq!(output.bias_applied, bias);
        assert_eq!(
            report.vendor_request_id.as_deref(),
            Some("transcript-fixture")
        );

        let calls = server.received_requests().await.unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|call| (call.method.as_str(), call.url.path()))
                .collect::<Vec<_>>(),
            [
                ("POST", UPLOAD),
                ("POST", SUBMIT),
                ("GET", POLL),
                ("GET", POLL),
                ("GET", POLL)
            ]
        );
        assert!(calls
            .iter()
            .all(|call| fixture::is_authenticated(call, AuthScheme::Raw)));
        assert_eq!(calls[0].headers[CONTENT_TYPE], "application/octet-stream");
        assert_eq!(calls[0].body, fixture::AUDIO);
        let mut expected = json!({"audio_url": UPLOADED, "speech_models":["assemblyai-stt-3-7"], "language_code":"en_uk"});
        if let Some(expected_terms) = expected_terms {
            expected["keyterms_prompt"] = expected_terms;
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&calls[1].body).unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn refuses_foreign_upload_endpoint_before_send() {
    let server = MockServer::start().await;
    upload(&server, UPLOADED).await;
    let report = adapter(&server)
        .run(request(
            "https://api.assemblyai.com.foreign.invalid/v2",
            InvalidKeyRule::Never,
            &[],
        ))
        .await
        .unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(
        matches!(report.outcome, Err(EngineFailure::Passthrough(failure)) if failure.code == "credential_scope_mismatch")
    );
}

#[tokio::test]
async fn refuses_foreign_upload_reference_before_submit() {
    let server = MockServer::start().await;
    upload(
        &server,
        "https://cdn.assemblyai.com.foreign.invalid/upload/audio-fixture",
    )
    .await;
    submit(&server, "transcript-fixture").await;
    fixture::mock_reply(&server, "GET", POLL, 200, completed()).await;
    let report = adapter(&server)
        .run(request(US, InvalidKeyRule::Never, &[]))
        .await
        .unwrap();
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls.len(),
        1,
        "do not ask the vendor to fetch a foreign URL"
    );
    assert_eq!(calls[0].url.path(), UPLOAD);
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: Outcome::MalformedReply,
            ..
        })
    ));
}

#[tokio::test]
async fn refuses_foreign_followup_id_before_poll() {
    let server = MockServer::start().await;
    upload(&server, UPLOADED).await;
    submit(&server, "https://api.assemblyai.com.foreign.invalid/poll").await;
    let report = adapter(&server)
        .run(request(US, InvalidKeyRule::Never, &[]))
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: Outcome::MalformedReply,
            ..
        })
    ));
}

#[tokio::test]
async fn does_not_follow_poll_redirect_or_fetch_result_urls() {
    let server = MockServer::start().await;
    upload(&server, UPLOADED).await;
    submit(&server, "transcript-fixture").await;
    Mock::given(method("GET"))
        .and(path(POLL))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/foreign", server.uri()).as_str()),
        )
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let report = adapter
        .run(request(US, InvalidKeyRule::Never, &[]))
        .await
        .unwrap();
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: Outcome::Unavailable,
            ..
        })
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 3);

    server.reset().await;
    upload(&server, UPLOADED).await;
    submit(&server, "transcript-fixture").await;
    let mut reply = completed();
    reply["audio_url"] = json!(format!("{}/foreign", server.uri()));
    fixture::mock_reply(&server, "GET", POLL, 200, reply).await;
    let report = adapter
        .run(request(US, InvalidKeyRule::Never, &[]))
        .await
        .unwrap();
    assert!(report.outcome.is_ok());
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn maps_documented_errors_without_retaining_vendor_text() {
    let vault = InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: None,
        error_code_field: None,
    });
    for (status, error, rule, expected, retry) in [
        (
            401,
            "Invalid API key",
            vault.clone(),
            Outcome::CredentialInvalid,
            None,
        ),
        (
            401,
            "Invalid API key",
            InvalidKeyRule::Never,
            Outcome::Refused,
            None,
        ),
        (
            400,
            "Your current account balance is negative. Please top up to continue using the API.",
            vault.clone(),
            Outcome::Billing,
            None,
        ),
        (
            400,
            "Invalid audio: echoed input",
            vault.clone(),
            Outcome::Refused,
            None,
        ),
        (
            429,
            "Too many requests",
            vault,
            Outcome::RateLimited,
            Some(3000),
        ),
    ] {
        let server = MockServer::start().await;
        upload(&server, UPLOADED).await;
        Mock::given(method("POST"))
            .and(path(SUBMIT))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("retry-after", "3")
                    .set_body_json(json!({"error":error})),
            )
            .mount(&server)
            .await;
        let report = adapter(&server).run(request(US, rule, &[])).await.unwrap();
        assert!(
            matches!(report.outcome, Err(EngineFailure::Classified {outcome, message, provider_code: None, retry_after_ms})
            if outcome == expected && message == common::TRANSCRIPTION_FAILURE && retry_after_ms == retry)
        );
    }
}

#[tokio::test]
async fn terminal_job_error_uses_fixed_message() {
    let server = MockServer::start().await;
    upload(&server, UPLOADED).await;
    submit(&server, "transcript-fixture").await;
    fixture::mock_reply(
        &server,
        "GET",
        POLL,
        200,
        json!({
            "id":"transcript-fixture", "status":"error", "error":"echoed audio data",
        }),
    )
    .await;
    let report = adapter(&server)
        .run(request(US, InvalidKeyRule::Never, &[]))
        .await
        .unwrap();
    assert!(
        matches!(report.outcome, Err(EngineFailure::Classified {outcome: Outcome::Refused, message, provider_code: None, ..})
        if message == common::TRANSCRIPTION_FAILURE)
    );
    assert_eq!(
        report.vendor_request_id.as_deref(),
        Some("transcript-fixture")
    );
    assert!(report.measurements.is_none());
}

#[tokio::test]
async fn an_accepted_transcript_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    upload(&server, UPLOADED).await;
    submit(&server, "transcript-fixture").await;
    fixture::mock_reply(&server, "GET", POLL, 200, completed()).await;
    Provider {
        server: &server,
        engine: &adapter(&server),
        request: &|| request(US, InvalidKeyRule::Never, &["Juniper"]),
        start: SUBMIT,
        ask: POLL,
        cancel: None,
        content: "Juniper",
    }
    .check()
    .await;
    let calls = server.received_requests().await.unwrap();
    let uploads = calls.iter().filter(|call| call.url.path() == UPLOAD);
    assert_eq!(uploads.count(), 2, "only a new job sends the recording");
}
