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
    (ScopedVault::new(Arc::new(resolver)), transport)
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
            "record_version": "37",
        }}))
        .unwrap()),
        Ok(serde_json::to_vec(&json!({"result": {"accepted": true}})).unwrap()),
    ]);
    let credential = vault.get_scoped("invented-wire-credential").await.unwrap();
    assert!(credential.expose() == bytes);
    assert_eq!(credential.record_version, "37");
    assert_eq!(
        report_provider_auth_failure(
            &vault,
            "invented-wire-credential",
            &credential.record_version,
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
