use super::*;
use serde_json::json;

#[test]
fn vault_evidence_requires_the_entire_status_and_code_predicate() {
    let mut evidence = InvalidKeyEvidence {
        status: 403,
        error_code: None,
        error_code_field: None,
    };
    assert!(evidence.matches(403, &json!({})));
    assert!(!evidence.matches(401, &json!({})));
    evidence.error_code = Some("invalid".into());
    assert!(!evidence.matches(403, &json!({"error":{"code":"invalid"}})));
    evidence.error_code_field = Some("/error/code".into());
    for body in [
        json!({}),
        json!({"error":{"code":403}}),
        json!({"error":{"code":"other"}}),
    ] {
        assert!(!evidence.matches(403, &body));
    }
    assert!(evidence.matches(403, &json!({"error":{"code":"invalid"}})));
    assert!(!evidence.matches(400, &json!({"error":{"code":"invalid"}})));
    evidence.error_code = None;
    assert!(!evidence.matches(403, &json!({"error":{"code":"invalid"}})));
}

#[test]
fn legacy_descriptors_are_exact_and_do_not_extend_to_other_providers() {
    let openai = legacy_descriptor("openai").unwrap();
    assert_eq!(openai.hosts.unwrap(), ["api.openai.com"]);
    assert_eq!(
        openai.auth.unwrap(),
        AuthDescriptor {
            header: "Authorization".into(),
            scheme: AuthScheme::Bearer
        }
    );
    let google = legacy_descriptor("google").unwrap();
    assert_eq!(google.hosts.unwrap(), ["generativelanguage.googleapis.com"]);
    assert_eq!(
        google.auth.unwrap(),
        AuthDescriptor {
            header: "x-goog-api-key".into(),
            scheme: AuthScheme::Raw
        }
    );
    assert!(legacy_descriptor("other").is_none());
}
