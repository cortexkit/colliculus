use super::*;
use crate::peers::fake::{RecordingVault, VaultCall, VaultReply};

fn payload(version: &str) -> VaultReply {
    VaultReply::Payload(ResolvedCredential::new(
        (b'A'..=b'Z').collect(),
        version.into(),
        None,
    ))
}

#[tokio::test]
async fn each_attempt_reads_its_admitted_id_once_without_caching() {
    let recording = Arc::new(RecordingVault::new());
    recording.script(
        "invented-admission-credential",
        vec![
            payload("11"),
            VaultReply::Error(CredentialErrorClass::AuthRequired),
            payload("12"),
        ],
    );
    recording.script("invented-other-credential", vec![payload("21")]);
    let vault = ScopedVault::new(recording.clone());
    {
        let credential = vault
            .get_scoped("invented-admission-credential")
            .await
            .unwrap();
        assert_eq!(credential.credential.record_version, "11");
        let exposed = String::from_utf8(credential.credential.expose().to_vec()).unwrap();
        assert!(!format!("{credential:?}").contains(&exposed));
        assert_eq!(recording.calls().len(), 1);
    }
    let error = vault
        .get_scoped("invented-admission-credential")
        .await
        .unwrap_err();
    assert_eq!(error.detail.class, RefusalClass::Permanent);
    assert_eq!(recording.calls().len(), 2);
    {
        let credential = vault.get_scoped("invented-other-credential").await.unwrap();
        assert_eq!(credential.credential.record_version, "21");
    }
    {
        let credential = vault
            .get_scoped("invented-admission-credential")
            .await
            .unwrap();
        assert_eq!(credential.credential.record_version, "12");
    }
    assert_eq!(
        recording.calls(),
        [
            "invented-admission-credential",
            "invented-admission-credential",
            "invented-other-credential",
            "invented-admission-credential",
        ]
        .map(|credential_id| VaultCall::GetScoped {
            credential_id: credential_id.into(),
        })
    );
}

#[tokio::test]
async fn all_resolver_classes_map_without_retrying_or_reporting() {
    use CredentialErrorClass::*;
    let cases = [
        (CredentialAbsent, RefusalClass::Permanent, None),
        (AuthRequired, RefusalClass::Permanent, None),
        (Unauthorized, RefusalClass::Permanent, None),
        (Permanent, RefusalClass::Permanent, None),
        (ContextOverflow, RefusalClass::Permanent, None),
        (InvalidResponse, RefusalClass::Permanent, None),
        (Unclassified, RefusalClass::Permanent, None),
        (Transient, RefusalClass::Transient, Some(5_000)),
        (Transport, RefusalClass::Transient, Some(5_000)),
        (Unavailable, RefusalClass::Transient, Some(5_000)),
    ];
    for (class, expected_class, retry_after_ms) in cases {
        let recording = Arc::new(RecordingVault::new());
        recording.script(
            "invented-refused-credential",
            vec![VaultReply::Error(class)],
        );
        let vault = ScopedVault::new(recording.clone());
        let refusal = vault
            .get_scoped("invented-refused-credential")
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "credential_unavailable", "{class:?}");
        assert_eq!(refusal.detail.class, expected_class, "{class:?}");
        assert_eq!(refusal.detail.retry_after_ms, retry_after_ms, "{class:?}");
        assert_eq!(
            refusal.message,
            "Credential invented-refused-credential is unavailable"
        );
        assert_eq!(
            recording.calls(),
            vec![VaultCall::GetScoped {
                credential_id: "invented-refused-credential".into(),
            }]
        );
    }
}

#[tokio::test]
async fn only_openai_401_reports_the_served_numeric_version() {
    let recording = Arc::new(RecordingVault::new());
    recording.script(
        "invented-report-credential",
        vec![payload("18446744073709551615")],
    );
    let vault = ScopedVault::new(recording.clone());
    let credential = vault
        .get_scoped("invented-report-credential")
        .await
        .unwrap();
    assert_eq!(
        report_provider_auth_failure(
            &vault,
            "invented-report-credential",
            &credential.credential.record_version,
            "openai",
            401,
        )
        .await
        .unwrap(),
        Some(true)
    );
    for (provider, status) in [
        ("google", 400),
        ("google", 401),
        ("google", 403),
        ("openai", 400),
        ("openai", 402),
        ("openai", 403),
        ("openai", 429),
        ("openai", 500),
    ] {
        assert_eq!(
            report_provider_auth_failure(
                &vault,
                "invented-report-credential",
                &credential.credential.record_version,
                provider,
                status,
            )
            .await
            .unwrap(),
            None
        );
    }
    for version in [
        "",
        "not-a-version",
        "-1",
        "1.0",
        " 1",
        "18446744073709551616",
    ] {
        assert_eq!(
            report_provider_auth_failure(
                &vault,
                "invented-report-credential",
                version,
                "openai",
                401,
            )
            .await
            .unwrap(),
            None
        );
    }
    // Descriptor-based reporting may use 403; the legacy helper above remains gated.
    assert!(vault
        .report_auth_failure("invented-report-credential", 7, 403)
        .await
        .unwrap());
    assert_eq!(
        recording.calls(),
        vec![
            VaultCall::GetScoped {
                credential_id: "invented-report-credential".into(),
            },
            VaultCall::ReportAuthFailure {
                credential_id: "invented-report-credential".into(),
                record_version: u64::MAX,
                provider_status: 401,
            },
            VaultCall::ReportAuthFailure {
                credential_id: "invented-report-credential".into(),
                record_version: 7,
                provider_status: 403,
            },
        ]
    );
}

#[tokio::test]
async fn scripted_descriptor_is_served_with_the_same_credential_version() {
    use colliculus_engines::engine::{AuthDescriptor, AuthScheme, KeyDescriptor};
    let recording = Arc::new(RecordingVault::new());
    let descriptor = KeyDescriptor {
        auth: Some(AuthDescriptor {
            header: "x-invented-auth".into(),
            scheme: AuthScheme::Raw,
        }),
        hosts: Some(vec![]),
        invalid_key: None,
    };
    recording.script(
        "invented-described-credential",
        vec![VaultReply::Described(ScopedCredential {
            credential: ResolvedCredential::new(Vec::new(), "73".into(), None),
            descriptor: descriptor.clone(),
        })],
    );
    let vault = ScopedVault::new(recording);
    let served = vault
        .get_scoped("invented-described-credential")
        .await
        .unwrap();
    assert_eq!(served.credential.record_version, "73");
    assert_eq!(served.descriptor, descriptor);
}
