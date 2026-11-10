use super::*;
use cortexkit_role_routing::{observe::ObserveKind, wire::reply_body};
use std::sync::Mutex;

struct Transport {
    calls: Mutex<Vec<(String, Value)>>,
    reply: Result<Vec<u8>, PeerError>,
}

#[tokio::test]
async fn engine_measurements_use_exact_contract_methods_and_payloads() {
    use cortexkit_role_routing::engine_measurements::{
        parse_engine_eval_request, parse_engine_report_request, EngineIdentity, EngineInput,
        EvaluationSet,
    };
    let transport = Arc::new(Transport {
        calls: Mutex::default(),
        reply: Ok(reply_body(&json!({})).unwrap()),
    });
    let client = RoutingClient::new(transport.clone());
    let report = EngineReportRequest::new(
        "invented-decision",
        cortexkit_role_media::describe::Kind::Transcribe,
        EngineIdentity::new("fixture", "fixture-model"),
        "done",
        EngineInput::default(),
        47,
    );
    client.engine_report(report.clone()).await.unwrap();
    let evaluation = EngineEvalRequest::new(
        cortexkit_role_media::describe::Kind::Transcribe,
        EngineIdentity::new("fixture", "fixture-model"),
        "wer",
        1.0 - 130.0 / 895.0,
        EvaluationSet::new("speech-bias-v1-synthetic", 100),
        1234,
    );
    client.engine_eval(evaluation.clone()).await.unwrap();
    let calls = transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, "route.engine_report");
    assert_eq!(parse_engine_report_request(&calls[0].1).unwrap(), report);
    assert_eq!(calls[1].0, "route.engine_eval");
    assert_eq!(parse_engine_eval_request(&calls[1].1).unwrap(), evaluation);
}
#[async_trait]
impl PeerTransport for Transport {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.calls.lock().unwrap().push((method.into(), params));
        self.reply.clone()
    }
}

#[tokio::test]
async fn describe_retains_open_groups_and_checks_routing_identity() {
    let describe = RoleDescribe::new(vec![], false).with_capability("future-group");
    let transport = Arc::new(Transport {
        calls: Mutex::default(),
        reply: Ok(reply_body(&describe).unwrap()),
    });
    let client = RoutingClient::new(transport.clone());
    assert_eq!(client.role_describe().await.unwrap(), describe);
    assert_eq!(
        *transport.calls.lock().unwrap(),
        vec![("role.describe".into(), json!({}))]
    );
    let mut wrong = describe;
    wrong.role = "wrong-role".into();
    let client = RoutingClient::new(Arc::new(Transport {
        calls: Mutex::default(),
        reply: Ok(reply_body(&wrong).unwrap()),
    }));
    assert_eq!(
        client.role_describe().await.unwrap_err().code,
        "routing_unavailable"
    );
}

#[tokio::test]
async fn routing_client_sends_exact_methods_and_params_and_rejects_bare_replies() {
    let transport = Arc::new(Transport {
        calls: Mutex::default(),
        reply: Ok(b"{}".to_vec()),
    });
    let client = RoutingClient::new(transport.clone());
    let request =
        AccountForRequest::new("fixture", "transcribe", "job", "job/1").with_hold_wait_max_s(0);
    assert_eq!(
        client.account_for(request.clone()).await.unwrap_err().code,
        "routing_unavailable"
    );
    let observation = AccountObserveRequest::new("job/1/finished", ObserveKind::RunFinished);
    assert_eq!(
        client
            .account_observe(observation.clone())
            .await
            .unwrap_err()
            .code,
        "routing_unavailable"
    );
    assert_eq!(
        *transport.calls.lock().unwrap(),
        vec![
            (
                "route.account_for".into(),
                serde_json::to_value(request).unwrap()
            ),
            (
                "route.account_observe".into(),
                serde_json::to_value(observation).unwrap()
            )
        ]
    );
}

#[tokio::test]
async fn routing_refusals_remain_distinct_from_transport_failure() {
    let transport = Transport {
        calls: Mutex::default(),
        reply: Err(PeerError::Refused(
            json!({"code":"account_hold", "message":"fixture", "detail":{"until_ms":1000}}),
        )),
    };
    let client = RoutingClient::new(Arc::new(transport));
    let refusal = client
        .account_for(AccountForRequest::new("fixture", "a", "job", "job/1"))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "routing_refused");
    assert_eq!(refusal.detail.class, RefusalClass::Transient);
    assert_eq!(refusal.detail.members["routing_code"], "account_hold");
    assert_eq!(refusal.detail.members["until_ms"], 1000);
}

#[cfg(feature = "test-fakes")]
mod recording {
    use super::*;
    use crate::peers::fake::{FailureObservationBehavior, RoutingPeerFake};
    use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn wrapper_declares_both_or_neither_and_records_refused_and_unanswered_observations() {
        let peer = RecordingRoutingPeer::new();
        let fake = RoutingPeerFake::new(peer.clone());
        let client = fake.client();
        for enabled in [true, false] {
            fake.declare_observations(enabled);
            let describe = client.role_describe().await.unwrap();
            assert_eq!(describe.serves("observe_backoff"), enabled);
            assert_eq!(describe.serves("observe_credential_refused"), enabled);
        }
        fake.declare_observations(true);
        let answer = client
            .account_for(AccountForRequest::new(
                "fixture",
                "transcribe",
                "job",
                "job/1",
            ))
            .await
            .unwrap();
        assert_eq!(answer.account.credential_id, "fixture-credential");
        for kind in [
            ObserveKind::TransientBackoff,
            ObserveKind::CredentialRefused,
        ] {
            let request = AccountObserveRequest::new("job/1/failure", kind);
            fake.failure_observations(FailureObservationBehavior::Answer);
            client.account_observe(request.clone()).await.unwrap();
            fake.failure_observations(FailureObservationBehavior::Refuse);
            assert_eq!(
                client
                    .account_observe(request.clone())
                    .await
                    .unwrap_err()
                    .code,
                "routing_refused"
            );
            fake.failure_observations(FailureObservationBehavior::NeverAnswer);
            assert!(tokio::time::timeout(
                Duration::from_millis(1),
                client.account_observe(request)
            )
            .await
            .is_err());
            client
                .account_observe(AccountObserveRequest::new(
                    "job/1/finished",
                    ObserveKind::RunFinished,
                ))
                .await
                .unwrap();
        }
        let calls = peer.calls();
        assert_eq!(calls.len(), 9);
        assert_eq!(calls[0].0, "route.account_for");
        for offset in [1, 5] {
            assert_eq!(calls[offset].1["event_id"], calls[offset + 1].1["event_id"]);
            assert_eq!(calls[offset].1["event_id"], calls[offset + 2].1["event_id"]);
            assert_eq!(calls[offset + 3].1["kind"], "run_finished");
        }
    }
}
