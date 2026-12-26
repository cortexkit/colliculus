use super::*;
use colliculus_engines::engine::{AuthScheme, InvalidKeyEvidence};

fn auth() -> AuthDescriptor {
    AuthDescriptor {
        header: "x-invented-auth".into(),
        scheme: AuthScheme::Raw,
    }
}

fn evidence() -> InvalidKeyEvidence {
    InvalidKeyEvidence {
        status: 403,
        error_code: None,
        error_code_field: None,
    }
}

#[test]
fn only_explicit_hosts_select_descriptor_mode_including_empty_hosts() {
    let mut descriptor = KeyDescriptor {
        auth: Some(auth()),
        hosts: Some(vec!["invented.invalid".into()]),
        invalid_key: Some(evidence()),
    };
    for provider in ["openai", "google", "invented-provider"] {
        let policy = effective_key(provider, &descriptor).unwrap();
        assert_eq!(policy.auth, auth());
        assert_eq!(policy.invalid_key, InvalidKeyRule::Vault(evidence()));
        assert!(policy.allows_host("INVENTED.invalid"));
        assert!(!policy.allows_host("suffix.invented.invalid"));
        assert!(!policy.allows_host("invented.invalid.evil"));
        assert!(policy.allows_url("https://invented.invalid/v1"));
        assert!(policy.allows_url("wss://invented.invalid/v1"));
        for url in [
            "http://invented.invalid/v1",
            "ws://invented.invalid/v1",
            "https://other.invalid/v1",
            "invented.invalid",
        ] {
            assert!(!policy.allows_url(url), "{url}");
        }
    }
    descriptor.hosts = Some(vec![]);
    let policy = effective_key("openai", &descriptor).unwrap();
    assert!(policy.hosts.is_empty());
    assert!(!policy.allows_host("api.openai.com"));
    descriptor.invalid_key = None;
    assert_eq!(
        effective_key("google", &descriptor).unwrap().invalid_key,
        InvalidKeyRule::Never
    );
    descriptor.auth = None;
    assert_eq!(
        effective_key("openai", &descriptor),
        Err(ScopeMismatch::NoAuth)
    );
}

#[test]
fn legacy_mode_ignores_other_descriptor_fields_and_knows_only_two_providers() {
    let descriptor = KeyDescriptor {
        auth: Some(auth()),
        hosts: None,
        invalid_key: Some(evidence()),
    };
    for (provider, host, header, scheme) in [
        (
            "openai",
            "api.openai.com",
            "Authorization",
            AuthScheme::Bearer,
        ),
        (
            "google",
            "generativelanguage.googleapis.com",
            "x-goog-api-key",
            AuthScheme::Raw,
        ),
    ] {
        let policy = effective_key(provider, &descriptor).unwrap();
        assert_eq!(
            policy.auth,
            AuthDescriptor {
                header: header.into(),
                scheme
            }
        );
        assert_eq!(policy.hosts, vec![host]);
        assert_eq!(policy.invalid_key, InvalidKeyRule::Legacy);
    }
    for provider in ["invented-provider", "OpenAI", "gemini", ""] {
        assert_eq!(
            effective_key(provider, &descriptor),
            Err(ScopeMismatch::NoHosts)
        );
    }
}

#[test]
fn listed_hosts_are_exact_and_empty_is_not_legacy() {
    let mut key = ListedKey {
        credential_id: "invented-listed-credential".into(),
        provider_ids: vec!["openai-platform".into()],
        fusiform_provider_id: Some("openai".into()),
        usable: true,
        hosts: None,
    };
    assert!(key.allows_host("openai", "API.OPENAI.COM"));
    assert!(!key.allows_host("openai", "other.api.openai.com"));
    key.hosts = Some(vec![]);
    assert!(!key.allows_host("openai", "api.openai.com"));
    key.hosts = Some(vec!["invented.invalid".into()]);
    assert!(key.allows_host("invented-provider", "INVENTED.INVALID"));
    key.hosts = None;
    assert!(!key.allows_host("invented-provider", "invented.invalid"));
}
