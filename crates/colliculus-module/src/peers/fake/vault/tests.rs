use super::*;

#[tokio::test]
async fn scoped_payload_versions_and_reports_are_recorded_in_order() {
    let vault = RecordingVault::new();
    let bytes = uuid::Uuid::new_v4().as_bytes().to_vec();
    vault.script(
        "invented-credential",
        vec![
            VaultReply::Payload(ResolvedCredential::new(bytes.clone(), "123".into(), None)),
            VaultReply::Error(CredentialErrorClass::AuthRequired),
        ],
    );
    let payload = vault.get_scoped("invented-credential").await.unwrap();
    assert!(payload.credential.expose() == bytes);
    assert_eq!(payload.credential.record_version, "123");
    assert!(!format!("{payload:?}").contains(&format!("{bytes:?}")));
    assert!(vault
        .report_auth_failure("invented-credential", 123, 401)
        .await
        .unwrap());
    assert_eq!(
        vault
            .get_scoped("invented-credential")
            .await
            .unwrap_err()
            .class,
        CredentialErrorClass::AuthRequired
    );
    assert_eq!(
        vault.calls(),
        vec![
            VaultCall::GetScoped {
                credential_id: "invented-credential".into()
            },
            VaultCall::ReportAuthFailure {
                credential_id: "invented-credential".into(),
                record_version: 123,
                provider_status: 401
            },
            VaultCall::GetScoped {
                credential_id: "invented-credential".into()
            }
        ]
    );
}

#[tokio::test]
async fn default_fixture_and_per_credential_scripts_are_independent_and_exhaustible() {
    let vault = RecordingVault::new();
    assert!(!vault
        .get_scoped("fixture-credential")
        .await
        .unwrap()
        .credential
        .expose()
        .is_empty());
    assert_eq!(
        vault
            .get_scoped("unknown-credential")
            .await
            .unwrap_err()
            .class,
        CredentialErrorClass::CredentialAbsent
    );
    let classes = [
        CredentialErrorClass::AuthRequired,
        CredentialErrorClass::CredentialAbsent,
        CredentialErrorClass::Unauthorized,
        CredentialErrorClass::Permanent,
        CredentialErrorClass::Transient,
        CredentialErrorClass::ContextOverflow,
        CredentialErrorClass::InvalidResponse,
        CredentialErrorClass::Transport,
        CredentialErrorClass::Unavailable,
        CredentialErrorClass::Unclassified,
    ];
    vault.script(
        "fixture-credential",
        classes.into_iter().map(VaultReply::Error).collect(),
    );
    vault.script(
        "other-credential",
        vec![VaultReply::Payload(ResolvedCredential::new(
            vec![0],
            "not-a-number".into(),
            None,
        ))],
    );
    for class in classes {
        assert_eq!(
            vault
                .get_scoped("fixture-credential")
                .await
                .unwrap_err()
                .class,
            class
        );
    }
    assert_eq!(
        vault
            .get_scoped("other-credential")
            .await
            .unwrap()
            .credential
            .record_version,
        "not-a-number"
    );
    assert_eq!(
        vault
            .get_scoped("fixture-credential")
            .await
            .unwrap_err()
            .class,
        CredentialErrorClass::CredentialAbsent
    );
    assert!(vault
        .report_auth_failure("fixture-credential", 1, 429)
        .await
        .is_err());
}
