use super::*;
use std::{collections::VecDeque, sync::Mutex};

type Call = (String, Value);

struct Transport {
    replies: Mutex<VecDeque<Result<Vec<u8>, PeerError>>>,
    calls: Mutex<Vec<Call>>,
}

#[async_trait]
impl PeerTransport for Transport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.calls.lock().unwrap().push((method.into(), params));
        self.replies.lock().unwrap().pop_front().unwrap()
    }
}

fn vault(replies: Vec<Result<Vec<u8>, PeerError>>) -> (ScopedVault, Arc<Transport>) {
    let transport = Arc::new(Transport {
        replies: Mutex::new(replies.into()),
        calls: Mutex::default(),
    });
    let resolver =
        ClaustrumCredentialResolver::with_target(Arc::new(ScopedTarget(transport.clone())), 0);
    (
        ScopedVault::new(Arc::new(ClientSource {
            resolver: Arc::new(resolver),
            watch: None,
        })),
        transport,
    )
}

#[test]
fn management_route_names_the_deployed_vault() {
    assert_eq!(
        vault_target(),
        RouteTarget::ManagementSurface {
            module_id: "claustrum".into(),
        }
    );
}

#[tokio::test]
async fn sdk_transport_sends_scoped_read_and_exact_report_params() {
    let bytes: Vec<u8> = (b'A'..=b'Z').collect();
    let (vault, transport) = vault(vec![
        Ok(serde_json::to_vec(&json!({"result": {
            "payload": bytes,
            "record_version": 37,
        }}))
        .unwrap()),
        Ok(serde_json::to_vec(&json!({"result": {"accepted": true}})).unwrap()),
    ]);
    let credential = vault.get_scoped("invented-wire-credential").await.unwrap();
    assert!(credential.credential.expose() == bytes);
    assert_eq!(credential.credential.record_version, "37");
    assert_eq!(credential.descriptor, KeyDescriptor::default());
    assert_eq!(
        report_provider_auth_failure(
            &vault,
            "invented-wire-credential",
            &credential.credential.record_version,
            "openai",
            401,
        )
        .await
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        *transport.calls.lock().unwrap(),
        vec![
            (
                "credential.get_scoped".into(),
                json!({"credential_id": "invented-wire-credential"})
            ),
            (
                "credential.report_auth_failure".into(),
                json!({
                    "credential_id": "invented-wire-credential",
                    "record_version": 37,
                    "provider_status": 401,
                })
            ),
        ]
    );
}

#[tokio::test]
async fn transport_and_wire_refusals_keep_classification_without_echoing_messages() {
    let cases = [
        (Err(PeerError::Unavailable), RefusalClass::Transient, Some(5_000)),
        (Err(PeerError::InvalidReply), RefusalClass::Permanent, None),
        (Ok(vec![0]), RefusalClass::Permanent, None),
        (Err(PeerError::Refused(json!({"code": "not_found", "message": "not forwarded", "detail": {"class": "permanent"}}))), RefusalClass::Permanent, None),
        (Ok(serde_json::to_vec(&json!({"result": {"error": {"code": "auth_required", "class": "auth_required", "message": "not forwarded"}}})).unwrap()), RefusalClass::Permanent, None),
        (Ok(serde_json::to_vec(&json!({"result": {"error": {"code": "store_error", "class": "transient", "message": "not forwarded"}}})).unwrap()), RefusalClass::Transient, Some(5_000)),
    ];
    for (reply, expected_class, retry_after_ms) in cases {
        let (vault, transport) = vault(vec![reply]);
        let refusal = vault
            .get_scoped("invented-wire-credential")
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "credential_unavailable");
        assert_eq!(refusal.detail.class, expected_class);
        assert_eq!(refusal.detail.retry_after_ms, retry_after_ms);
        assert_eq!(
            refusal.message,
            "Credential invented-wire-credential is unavailable"
        );
        assert_eq!(transport.calls.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn auth_report_refusal_is_safe_and_is_not_retried() {
    let (vault, transport) = vault(vec![Err(PeerError::Unavailable)]);
    let refusal =
        report_provider_auth_failure(&vault, "invented-wire-credential", "19", "openai", 401)
            .await
            .unwrap_err();
    assert_eq!(refusal.code, "credential_unavailable");
    assert_eq!(refusal.detail.class, RefusalClass::Transient);
    assert_eq!(refusal.detail.retry_after_ms, Some(5_000));
    assert_eq!(transport.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn sdk_read_carries_the_vault_descriptor_with_the_served_key() {
    let (vault, _) = vault(vec![Ok(serde_json::to_vec(&json!({"result": {
        "payload": [1, 2, 3],
        "record_version": 4,
        "auth": {"header": "xi-api-key", "scheme": "raw"},
        "hosts": ["invented.invalid"],
        "invalid_key": {"status": 401, "error_code": "invalid_api_key", "error_code_field": "/detail/status"},
    }}))
    .unwrap())]);
    let credential = vault
        .get_scoped("invented-descriptor-credential")
        .await
        .unwrap();
    assert_eq!(
        credential.descriptor,
        KeyDescriptor {
            auth: Some(AuthDescriptor {
                header: "xi-api-key".into(),
                scheme: AuthScheme::Raw,
            }),
            hosts: Some(vec!["invented.invalid".into()]),
            invalid_key: Some(InvalidKeyEvidence {
                status: 401,
                error_code: Some("invalid_api_key".into()),
                error_code_field: Some("/detail/status".into()),
            }),
        }
    );
    // The descriptor moves out of the client's record; it is not kept twice.
    assert!(credential.credential.auth.is_none() && credential.credential.hosts.is_none());
}

#[tokio::test]
async fn sdk_read_bearer_scheme_and_empty_hosts_are_preserved() {
    let (vault, _) = vault(vec![Ok(serde_json::to_vec(&json!({"result": {
        "payload": [1],
        "record_version": 1,
        "auth": {"header": "authorization", "scheme": "bearer"},
        "hosts": [],
        "invalid_key": null,
    }}))
    .unwrap())]);
    let descriptor = vault
        .get_scoped("invented-bearer-credential")
        .await
        .unwrap()
        .descriptor;
    assert_eq!(descriptor.auth.unwrap().scheme, AuthScheme::Bearer);
    // An explicit empty list allows no host; it must not fall back to compiled hosts.
    assert_eq!(descriptor.hosts, Some(vec![]));
    assert_eq!(descriptor.invalid_key, None);
}

#[tokio::test]
async fn sdk_read_maps_every_served_scheme_and_keeps_unknown_ones_unsendable() {
    // fal's descriptor exactly as the vault serves it (claustrum
    // `get_scoped_descriptor_golden_cases`), then the other prefixed forms.
    let read = |auth: serde_json::Value| async move {
        let (vault, _) = vault(vec![Ok(serde_json::to_vec(&json!({"result": {
            "payload": [1],
            "record_version": 1,
            "auth": auth,
            "hosts": ["api.fal.ai", "fal.run", "queue.fal.run"],
            "invalid_key": null,
        }}))
        .unwrap())]);
        vault
            .get_scoped("invented-scheme-credential")
            .await
            .unwrap()
            .descriptor
            .auth
            .unwrap()
            .scheme
    };
    for (wire, scheme) in [
        ("key", AuthScheme::Key),
        ("token", AuthScheme::Token),
        ("basic", AuthScheme::Basic),
        ("digest-of-the-future", AuthScheme::Unsupported),
    ] {
        assert_eq!(
            read(json!({"header": "authorization", "scheme": wire})).await,
            scheme
        );
    }
    assert_eq!(AuthScheme::Key.prefix(), Some(&b"Key "[..]));
    assert_eq!(AuthScheme::Unsupported.prefix(), None);
}

#[test]
fn listed_key_preserves_catalog_and_account_provider_ids_separately() {
    let row = ListedCredential {
        id: "invented-fusiform-credential".into(),
        categories: vec!["media-provider".into()],
        fusiform_provider_id: Some("openai".into()),
        provider_ids: vec!["openai-platform".into()],
        hosts: Some(vec!["invented.invalid".into()]),
        state: "active".into(),
        ..ListedCredential::default()
    };
    assert_eq!(
        map_listed(row),
        Some(ListedKey {
            credential_id: "invented-fusiform-credential".into(),
            provider_ids: vec!["openai-platform".into()],
            fusiform_provider_id: Some("openai".into()),
            usable: true,
            hosts: Some(vec!["invented.invalid".into()]),
        })
    );
}

#[test]
fn legacy_listing_matches_explicit_provider_ids_not_serves() {
    let row = ListedCredential {
        id: "invented-list-credential".into(),
        categories: vec!["media-provider".into()],
        provider_ids: vec!["google".into(), "openai".into(), "invented-provider".into()],
        state: "active".into(),
        ..ListedCredential::default()
    };
    let listed = map_listed(row.clone()).unwrap();
    assert_eq!(
        listed.account_providers("google").collect::<Vec<_>>(),
        ["google"]
    );
    assert_eq!(
        listed.account_providers("openai").collect::<Vec<_>>(),
        ["openai"]
    );
    let mut unmapped = row.clone();
    unmapped.provider_ids = vec!["invented-provider".into()];
    unmapped.serves = vec!["openai".into(), "google".into()];
    assert!(map_listed(unmapped)
        .unwrap()
        .account_providers("openai")
        .next()
        .is_none());
    let mut not_media = row.clone();
    not_media.categories = vec!["invented-category".into()];
    assert!(map_listed(not_media).is_none());
    for state in ["", "invented-state", "ACTIVE", "needs_reauth", "disabled"] {
        let mut inactive = row.clone();
        inactive.state = state.into();
        assert!(!map_listed(inactive).unwrap().usable);
    }
}

#[tokio::test]
async fn sdk_list_sends_metadata_only_and_maps_the_scoped_rows() {
    let (vault, transport) = vault(vec![Ok(serde_json::to_vec(&json!({"result": {
        "credentials": [{ "id": "invented-listed-credential", "categories": ["media-provider"],
            "type": "api_key", "serves": [], "provider_ids": ["openai"],
            "state": "active", "record_version": 3, "operations": ["read"] },
            { "id": "invented-catalog-credential", "categories": ["media-provider"],
             "type": "api_key", "serves": [], "provider_ids": ["openai-platform"],
             "fusiform_provider_id": "openai", "hosts": ["invented.invalid"],
            "state": "active", "record_version": 5, "operations": ["read"] }],
        "view": "invented-view"
    }}))
    .unwrap())]);
    assert_eq!(
        vault.list().await.unwrap(),
        vec![
            ListedKey {
                credential_id: "invented-listed-credential".into(),
                provider_ids: vec!["openai".into()],
                fusiform_provider_id: None,
                usable: true,
                hosts: None,
            },
            ListedKey {
                credential_id: "invented-catalog-credential".into(),
                provider_ids: vec!["openai-platform".into()],
                fusiform_provider_id: Some("openai".into()),
                usable: true,
                hosts: Some(vec!["invented.invalid".into()]),
            },
        ]
    );
    assert_eq!(
        *transport.calls.lock().unwrap(),
        vec![("credential.list_scoped".into(), json!({}))]
    );
}

#[tokio::test]
async fn structured_module_refusals_keep_their_credential_class() {
    for (code, class, expected) in [
        ("auth_required", "permanent", RefusalClass::Permanent),
        ("invented-unavailable", "transient", RefusalClass::Transient),
        ("invented-denied", "unauthorized", RefusalClass::Permanent),
    ] {
        let (vault, _) = vault(vec![Err(PeerError::Refused(
            json!({"code": code, "message": "not forwarded", "detail": {"class": class}}),
        ))]);
        let refusal = vault
            .get_scoped("invented-refused-credential")
            .await
            .unwrap_err();
        assert_eq!(refusal.detail.class, expected);
        assert_eq!(
            refusal.message,
            "Credential invented-refused-credential is unavailable"
        );
    }
}

#[tokio::test]
async fn watch_decoder_yields_changes_and_closes_on_invalid_or_terminal_input() {
    let valid = serde_json::to_vec(&json!({"kind": "changed", "epoch": "invented-epoch", "seq": 1, "view": "invented-view", "keys": "invented-digest"})).unwrap();
    let mut changes = decode_changes(futures_util::stream::iter(vec![
        valid.clone(),
        vec![],
        valid.clone(),
    ]));
    assert_eq!(changes.next().await, Some(()));
    assert_eq!(changes.next().await, None);
    let mut ended = decode_changes(futures_util::stream::iter(vec![valid]));
    assert_eq!(ended.next().await, Some(()));
    assert_eq!(ended.next().await, None);
}

#[test]
fn watch_omits_explicit_identity_and_preserves_unary_route_options() {
    use std::{collections::BTreeMap, time::Duration};
    use subc_client_rs::ConsumerIdentity;
    let options = CallOptions {
        consumer_identity: Some(ConsumerIdentity {
            module_id: "invented-module".into(),
            launch_nonce: uuid::Uuid::new_v4().to_string(),
        }),
        timeout: Duration::from_secs(3),
        route_retry_deadline: Duration::from_secs(7),
        role_versions: Some(BTreeMap::from([("media-provider".into(), "1".into())])),
        ..CallOptions::default()
    };
    let watch = watch_options(&options);
    assert!(watch.consumer_identity.is_none());
    assert_eq!(watch.route_open_timeout, options.timeout);
    assert_eq!(watch.route_retry_deadline, options.route_retry_deadline);
    assert_eq!(watch.priority, options.priority);
    assert_eq!(watch.admission_class, options.admission_class);
    assert_eq!(watch.role_versions, options.role_versions);
    assert_eq!(
        serde_json::from_slice::<Value>(&watch_request()).unwrap(),
        json!({"method": "auth.watch_scoped", "params": {}})
    );
}
