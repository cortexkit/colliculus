use super::*;
use crate::{
    batch_transcription::test_fixtures as fixture,
    engine::{AuthScheme, EngineFailure, InvalidKeyEvidence, InvalidKeyRule},
};
use cortexkit_role_media::{
    bias::{BiasApplied, BiasLimit, BiasUnit},
    jobs::JobOutput,
};
use serde_json::{json, Value};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

const ORIGIN: &str = "https://api.deepgram.com/v1";
const LISTEN: &str = "/v1/listen";

fn row() -> crate::rows::EngineRow {
    fixture::row("deepgram", "nova-3")
}

fn request(base: &str, rule: InvalidKeyRule, language: &str, terms: &[&str]) -> EngineRequest {
    fixture::request(
        &row(),
        base,
        &["api.deepgram.com"],
        AuthScheme::Token,
        rule,
        language,
        terms,
    )
}

fn adapter(server: &MockServer) -> Deepgram {
    let mut adapter = Deepgram::new().with_timeout(Duration::from_secs(2));
    adapter.0.mock_origin = Some(Url::parse(&server.uri()).unwrap());
    adapter
}

fn completed() -> Value {
    json!({
        "metadata":{"request_id":"listen-fixture", "duration":12.34, "channels":1},
        "results":{"channels":[{"alternatives":[{"transcript":"Hi, Juniper.", "words":[]}]}]},
    })
}

#[test]
fn row_uses_catalog_base_and_declares_languages_and_token_bias() {
    let row = row();
    assert_eq!(row.family, Family::Deepgram);
    assert_eq!(
        crate::rows::request_url(ORIGIN, &row),
        format!("https://api.deepgram.com{LISTEN}")
    );
    assert_eq!(
        row.rate_keys,
        [
            "rate.input_audio.per_second.multilingual.off",
            "rate.input_audio.per_second.multilingual.on"
        ]
    );
    assert_eq!(
        row.engine.bias_limit,
        Some(BiasLimit::new(BiasUnit::Token, 500))
    );
    for (input, expected) in [
        ("en-au", "en-AU"),
        ("de-CH", "de-CH"),
        ("fr-BE", "fr"),
        ("multi", "multi"),
    ] {
        assert_eq!(language_code(input).unwrap(), expected);
    }
}

#[tokio::test]
async fn listen_sends_audio_and_ranked_keyterms_with_exact_pricing_selector() {
    for (input, wire_language, selector) in [("en-au", "en-AU", "off"), ("multi", "multi", "on")] {
        let server = MockServer::start().await;
        fixture::mock_reply(&server, "POST", LISTEN, 200, completed()).await;
        let oversized = "é".repeat(250);
        let request = request(
            ORIGIN,
            InvalidKeyRule::Never,
            input,
            &["Juniper & Cedar", "Maple", &oversized, "Birch"],
        );
        let selectors = price_selectors(row().family, &request.request.input, &request.terms);
        let report = adapter(&server).run(request).await.unwrap();
        fixture::assert_usage(&report, "multilingual", selector);
        assert_eq!(report.selectors, selectors);
        let JobOutput::Transcribe(output) = report.outcome.unwrap() else {
            panic!("expected transcript")
        };
        assert_eq!(output.text, "Hi, Juniper.");
        assert_eq!(output.bias_applied, Some(BiasApplied::new(2, 2, false)));
        assert_eq!(report.vendor_request_id.as_deref(), Some("listen-fixture"));
        let calls = server.received_requests().await.unwrap();
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert!(fixture::is_authenticated(call, AuthScheme::Token));
        assert_eq!(call.headers[CONTENT_TYPE], "audio/wav");
        assert_eq!(call.body, fixture::AUDIO);
        assert_eq!(
            call.url.query_pairs().collect::<Vec<_>>(),
            [
                ("model".into(), "nova-3".into()),
                ("language".into(), wire_language.into()),
                ("keyterm".into(), "Juniper & Cedar".into()),
                ("keyterm".into(), "Maple".into()),
            ]
        );
    }
}

#[tokio::test]
async fn refuses_foreign_listen_host_before_send() {
    let server = MockServer::start().await;
    fixture::mock_reply(&server, "POST", LISTEN, 200, completed()).await;
    let report = adapter(&server)
        .run(request(
            "https://api.deepgram.com.foreign.invalid/v1",
            InvalidKeyRule::Never,
            "en",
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
async fn does_not_follow_listen_redirect_or_fetch_result_urls() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(LISTEN))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/foreign", server.uri()).as_str()),
        )
        .mount(&server)
        .await;
    let adapter = adapter(&server);
    let report = adapter
        .run(request(ORIGIN, InvalidKeyRule::Never, "en", &[]))
        .await
        .unwrap();
    assert!(matches!(
        report.outcome,
        Err(EngineFailure::Classified {
            outcome: common::Outcome::Unavailable,
            ..
        })
    ));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);

    server.reset().await;
    let mut reply = completed();
    reply["results"]["url"] = json!(format!("{}/foreign", server.uri()));
    fixture::mock_reply(&server, "POST", LISTEN, 200, reply).await;
    let report = adapter
        .run(request(ORIGIN, InvalidKeyRule::Never, "en", &[]))
        .await
        .unwrap();
    assert!(report.outcome.is_ok());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn maps_documented_errors_without_retaining_vendor_text() {
    let vault = InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: Some("INVALID_AUTH".into()),
        error_code_field: Some("/err_code".into()),
    });
    for (status, code, rule, expected, retry) in [
        (
            401,
            "INVALID_AUTH",
            vault.clone(),
            common::Outcome::CredentialInvalid,
            None,
        ),
        (
            401,
            "INVALID_AUTH",
            InvalidKeyRule::Never,
            common::Outcome::Refused,
            None,
        ),
        (
            401,
            "SOMETHING_ELSE",
            vault.clone(),
            common::Outcome::Refused,
            None,
        ),
        (
            402,
            "ASR_PAYMENT_REQUIRED",
            vault.clone(),
            common::Outcome::Billing,
            None,
        ),
        (
            429,
            "TOO_MANY_REQUESTS",
            vault,
            common::Outcome::RateLimited,
            Some(3000),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(LISTEN))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("retry-after", "3")
                    .set_body_json(json!({"err_code":code, "err_msg":"echoed audio data"})),
            )
            .mount(&server)
            .await;
        let report = adapter(&server)
            .run(request(ORIGIN, rule, "en", &[]))
            .await
            .unwrap();
        assert!(
            matches!(report.outcome, Err(EngineFailure::Classified {outcome, message, provider_code: None, retry_after_ms})
            if outcome == expected && message == common::TRANSCRIPTION_FAILURE && retry_after_ms == retry)
        );
    }
}
