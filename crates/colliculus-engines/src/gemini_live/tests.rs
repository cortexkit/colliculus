use super::*;
use crate::engine::{AuthDescriptor, AuthScheme, ClassifiedOutcome as Outcome, InvalidKeyRule};
use serde_json::{json, Value};
use wiremock::{
    matchers::{body_json, header, method, path},
    Mock, MockServer, ResponseTemplate,
};

mod websocket;

const HEADER: &str = "x-goog-api-key";
const PLACEHOLDER: &str = "invented-header-value";
const ID: &str = "v1_invented";
const ISSUE: u64 = 1_798_497_600_000;
const TIMEOUT: Duration = Duration::from_secs(2);

fn credential(name: &str) -> EngineCredential {
    EngineCredential::new(
        PLACEHOLDER.as_bytes(),
        AuthDescriptor {
            header: name.into(),
            scheme: AuthScheme::Raw,
        },
        InvalidKeyRule::Never,
    )
    .with_hosts(vec!["127.0.0.1".into()])
}

fn suffix() -> String {
    "ab".repeat(32)
}

fn interactions() -> &'static str {
    "/v1beta/interactions"
}

fn base(server: &MockServer) -> String {
    format!("{}/v1beta/", server.uri())
}

fn create<'a>(
    base_url: &'a str,
    credential: &'a EngineCredential,
    tools: &'a [VoiceTool],
) -> CreateRequest<'a> {
    CreateRequest {
        model: LiveModel::Live1,
        base_url,
        credential,
        tools,
        voice: "Charon",
        system_instruction: "Invented prompt.",
        silent_seed: "Invented context.",
    }
}

fn interaction<'a>(base_url: &'a str, credential: &'a EngineCredential) -> InteractionRequest<'a> {
    InteractionRequest {
        base_url,
        credential,
        interaction_id: ID,
    }
}

fn expect_failure(error: &EngineFailure, expected: Outcome) {
    let EngineFailure::Classified { outcome, .. } = error else {
        panic!("expected a classified error")
    };
    assert_eq!(*outcome, expected);
}

#[tokio::test]
async fn create_sends_the_google_body_and_the_vault_header() {
    let tools: Vec<_> = ["ask", "hand_off", "wait_for_user"]
        .into_iter()
        .map(|name| VoiceTool {
            name: name.into(),
            description: "Invented function.".into(),
            parameters: json!({"type":"object"}),
        })
        .collect();
    for (model, wire_model, thinking, name) in [
        (LiveModel::Live1, "gemini-live-1", "minimal", HEADER),
        (
            LiveModel::Live1,
            "gemini-live-1",
            "minimal",
            "x-invented-vault-header",
        ),
        (LiveModel::Duplex1, "gemini-live-duplex-1", "low", HEADER),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST")).and(path(interactions())).and(header(name, PLACEHOLDER))
            .and(body_json(json!({
                "model":wire_model, "store":false,
                "system_instruction":"Invented prompt.",
                "tools":[
                    {"type":"function","name":"ask","description":"Invented function.","parameters":{"type":"object"}},
                    {"type":"function","name":"hand_off","description":"Invented function.","parameters":{"type":"object"}},
                    {"type":"function","name":"wait_for_user","description":"Invented function.","parameters":{"type":"object"}},
                ],
                "generation_config":{"thinking_level":thinking,"speech_config":[{"voice":"Charon"}]},
                "input":"Invented context.","input_mode":"silent"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":ID,"model":wire_model,"status":"idle"})))
            .expect(1).mount(&server).await;
        let id = GeminiLive::new(TIMEOUT)
            .create(CreateRequest {
                model,
                ..create(&base(&server), &credential(name), &tools)
            })
            .await
            .unwrap();
        assert_eq!(id, ID);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].url.query().is_none());
        if name != HEADER {
            assert!(!requests[0].headers.contains_key(HEADER));
        }
    }
}

#[tokio::test]
async fn create_distinguishes_account_refusals_from_unknown_outcomes() {
    for (status, uncertain, delay, outcome) in [
        (400, false, false, Outcome::Refused),
        (401, false, false, Outcome::CredentialInvalid),
        (403, false, false, Outcome::CredentialInvalid),
        (503, true, false, Outcome::Unavailable),
        (200, true, false, Outcome::MalformedReply),
        (200, true, true, Outcome::Unavailable),
    ] {
        let server = MockServer::start().await;
        let response = ResponseTemplate::new(status)
            .set_body_json(json!({"error":{"code":PLACEHOLDER,"message":PLACEHOLDER}}));
        let response = if delay {
            response.set_delay(TIMEOUT)
        } else {
            response
        };
        Mock::given(method("POST"))
            .and(path(interactions()))
            .respond_with(response)
            .expect(1)
            .mount(&server)
            .await;
        let error = GeminiLive::new(if delay {
            Duration::from_millis(300)
        } else {
            TIMEOUT
        })
        .create(create(&base(&server), &credential(HEADER), &[]))
        .await
        .unwrap_err();
        assert!(!format!("{error:?}").contains(PLACEHOLDER));
        match error {
            CreateError::Unknown(error) => {
                assert!(uncertain);
                expect_failure(&error, outcome);
            }
            CreateError::Refused(error) => {
                assert!(!uncertain);
                expect_failure(&error, outcome);
            }
        }
    }
}

async fn mint_reply(server: &MockServer, expected: &str, expires_at: Value) {
    Mock::given(method("POST"))
        .and(path(format!("{}/{ID}/auth_tokens", interactions())))
        .and(header(HEADER, PLACEHOLDER))
        .and(body_json(json!({"expire_time":expected})))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"auth_token":format!("auth_tokens/{}", suffix()),"expires_at":expires_at}),
        ))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn mint_preserves_the_exact_bound_and_requests_a_whole_second() {
    // Test a whole-second TTL cap and a fractional, sub-second admission bound.
    for (bound_ms, answer_ms, vendor_ms, wire_time) in [
        (
            ISSUE + 120_000,
            ISSUE + 60_000,
            ISSUE + 60_000,
            "2026-12-28T22:41:00Z",
        ),
        (
            ISSUE + 500,
            ISSUE + 500,
            ISSUE + 1_000,
            "2026-12-28T22:40:01Z",
        ),
    ] {
        let server = MockServer::start().await;
        mint_reply(&server, wire_time, json!(wire_time)).await;
        let credential = credential(HEADER);
        let result = GeminiLive::new(TIMEOUT)
            .mint(
                interaction(&base(&server), &credential),
                PassLifetime {
                    issued_at_ms: ISSUE,
                    token_max_ttl_ms: 60_000,
                    bound_ms,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.expires_at_ms, answer_ms);
        assert_eq!(result.vendor_expires_at_ms, vendor_ms);
        assert!(result.pass.expose() == format!("auth_tokens/{}", suffix()));
        assert!(result.revoke_id.expose() == suffix());
        let address = reqwest::Url::parse(result.connect_url.expose()).unwrap();
        assert_eq!(address.scheme(), "https");
        assert_eq!(address.path(), format!("{}/{ID}:webrtc", interactions()));
        assert!(address.query_pairs().eq([(
            std::borrow::Cow::Borrowed("auth_token"),
            std::borrow::Cow::Borrowed(result.pass.expose())
        )]));
        assert!(!result.connect_url.expose().contains(PLACEHOLDER));
        for value in [
            format!("{result:?}"),
            format!("{} {:?}", result.pass, result.pass),
            format!("{} {:?}", result.connect_url, result.connect_url),
            format!("{} {:?}", result.revoke_id, result.revoke_id),
            format!("{credential:?}"),
        ] {
            for secret in [
                result.pass.expose(),
                result.revoke_id.expose(),
                result.connect_url.expose(),
                PLACEHOLDER,
            ] {
                assert!(!value.contains(secret), "a secret was rendered");
            }
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn mint_revokes_a_reply_with_any_other_expiry_by_suffix_only() {
    const REQUESTED: &str = "2026-12-28T22:41:00Z";
    for reply in [
        json!("2026-12-28T22:41:01Z"),
        json!("2026-12-28T22:40:59Z"),
        json!("2026-12-28T22:41:00.001Z"),
        Value::Null,
    ] {
        let server = MockServer::start().await;
        mint_reply(&server, REQUESTED, reply).await;
        Mock::given(method("DELETE"))
            .and(path(format!(
                "{}/{ID}/auth_tokens/{}",
                interactions(),
                suffix()
            )))
            .and(header(HEADER, PLACEHOLDER))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let error = GeminiLive::new(TIMEOUT)
            .mint(
                interaction(&base(&server), &credential(HEADER)),
                PassLifetime {
                    issued_at_ms: ISSUE,
                    token_max_ttl_ms: 60_000,
                    bound_ms: ISSUE + 120_000,
                },
            )
            .await
            .unwrap_err();
        expect_failure(&error, Outcome::MalformedReply);
        assert!(!format!("{error:?}").contains(&suffix()));
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|request| request.url.query().is_none()));
    }
}

#[tokio::test]
async fn stopping_and_revoking_fail_for_good_only_after_a_clear_refusal() {
    for (status, refused) in [
        (400, true),
        (401, true),
        (403, true),
        (408, false),
        (429, false),
        (500, false),
        (503, false),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(format!("{}/live", interactions())))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .respond_with(ResponseTemplate::new(status))
            .expect(1)
            .mount(&server)
            .await;
        let (base, credential) = (base(&server), credential(HEADER));
        let engine = GeminiLive::new(TIMEOUT);
        let error = engine
            .cancel(interaction(&base, &credential))
            .await
            .unwrap_err();
        assert_eq!(is_refusal(&error), refused, "cancel {status}");
        let revoke_id = RevokeId::from_suffix(&suffix()).unwrap();
        let error = engine
            .revoke(interaction(&base, &credential), &revoke_id)
            .await
            .unwrap_err();
        assert_eq!(is_refusal(&error), refused, "revoke {status}");
    }

    // Nobody listens there any more.
    let base = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}/v1beta/", listener.local_addr().unwrap())
    };
    let error = GeminiLive::new(TIMEOUT)
        .cancel(interaction(&base, &credential(HEADER)))
        .await
        .unwrap_err();
    assert!(!is_refusal(&error));
}

#[tokio::test]
async fn elapsed_admission_and_disallowed_host_send_nothing() {
    let server = MockServer::start().await;
    let base = base(&server);
    let engine = GeminiLive::new(TIMEOUT);
    let error = engine
        .mint(
            interaction(&base, &credential(HEADER)),
            PassLifetime {
                issued_at_ms: ISSUE,
                token_max_ttl_ms: 60_000,
                bound_ms: ISSUE,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, EngineFailure::Passthrough(failure) if failure.code == "admission_lapsed")
    );
    let forbidden = credential(HEADER).with_hosts(vec!["other.invalid".into()]);
    assert!(matches!(
        engine.create(create(&base, &forbidden, &[])).await,
        Err(CreateError::Refused(_))
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn a_refusal_names_the_field_but_never_quotes_the_request() {
    let refusal = |code: &str, message: &str| {
        wire::refusal_names(&json!({"error": {"code": code, "message": message}}))
    };
    // Google's answer to a voice sent as an object.
    assert_eq!(
        refusal(
            "invalid_request",
            "Unknown parameter 'voice' at 'generation_config.speech_config'."
        ),
        (
            "invalid_request".into(),
            "voice generation_config.speech_config".into()
        )
    );
    assert_eq!(
        refusal(
            "AIzaInvented",
            "Bad value 'Ada wants the March plan' for Ada"
        ),
        (String::new(), String::new())
    );
    assert_eq!(wire::refusal_names(&json!("page")), Default::default());
}
