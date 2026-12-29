use super::*;
use cortexkit_role_routing::{observe::ObserveKind, wire::reply_body};
use std::sync::Mutex;

#[test]
fn terminal_route_error_retains_the_peer_refusal() {
    let body = subc_protocol::ErrorBody::new("unknown_channel", "route has closed");
    let error = CallError::RouteDead(Box::new(body));
    let PeerError::Refused(refusal) = PeerError::from_call_error(&error) else {
        panic!("a terminal route error must retain the refusal body");
    };
    assert_eq!(
        refusal,
        json!({"code":"unknown_channel", "message":"route has closed"})
    );
}

#[test]
fn routing_observation_wire_examples_use_live_serializer() {
    let admission: AccountForAnswer = serde_json::from_value(json!({
        "admission":{"id":"invented-job/1","state":"active"},
        "account":{"provider":"openai","account_id":"invented-account","credential_id":"invented-credential","method":"api_key"},
        "pin":{"id":"invented-pin","generation":1,"affinity_expires_at_ms":9000,"admission_valid_until_ms":8000,"lease_valid_until_ms":9000,"mode":"admit"},
        "reason":{"code":"headroom","decision_id":"invented-decision","policy_version":"1","quota_age_band":"fresh"}
    })).unwrap();
    let success = colliculus_core::routing::served_observation(&admission, 2000);
    let started =
        AccountObserveRequest::new("invented-job/1/started", ObserveKind::AdmissionStarted)
            .with_admission_id("invented-job/1")
            .with_run_id("invented-job")
            .with_observed_at_ms(1000);
    for (name, request) in [("success", success), ("admission_started", started)] {
        let params = serde_json::to_value(request).unwrap();
        cortexkit_role_routing::observe::parse_account_observe_request_serving(
            &params,
            &["account_observe_success".to_owned()],
        )
        .unwrap();
        let bytes = Envelope::Management
            .encode("route.account_observe", params.clone())
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            json!({"method":"route.account_observe","params":params})
        );
        if let Ok(dir) = std::env::var("COLLICULUS_ROUTING_WIRE_DIR") {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                std::path::Path::new(&dir).join(format!("{name}.json")),
                bytes,
            )
            .unwrap();
        }
    }
}

#[cfg(feature = "test-fakes")]
mod bus {
    use super::*;
    use crate::peers::fake::bus::RecordingBus;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ChangingTransport {
        calls: Mutex<Vec<(String, Value)>>,
        describe: Mutex<Value>,
        down: AtomicBool,
    }

    #[async_trait]
    impl PeerTransport for ChangingTransport {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
            self.calls.lock().unwrap().push((method.into(), params));
            if self.down.load(Ordering::Acquire) {
                return Err(PeerError::Unavailable);
            }
            let body = if method == "role.describe" {
                self.describe.lock().unwrap().clone()
            } else {
                json!({"observation":{"id":"invented-applied","duplicate":false,"bound":true,"effects":[]}})
            };
            Ok(reply_body(&body).unwrap())
        }
    }

    fn fixture(
        capability: Option<bool>,
    ) -> (
        RoutingClient,
        Arc<ChangingTransport>,
        Arc<RecordingBus>,
        Arc<BusSession>,
    ) {
        let mut describe = serde_json::to_value(RoleDescribe::new(vec![], false)).unwrap();
        match capability {
            Some(true) => describe["capabilities"] = json!([ROUTE_FACT_STREAM]),
            Some(false) => describe["capabilities"] = json!([]),
            None => {
                describe.as_object_mut().unwrap().remove("capabilities");
            }
        }
        let transport = Arc::new(ChangingTransport {
            calls: Mutex::default(),
            describe: Mutex::new(describe),
            down: AtomicBool::new(false),
        });
        let fake = Arc::new(RecordingBus::default());
        let bus = Arc::new(BusSession::default());
        bus.install(fake.clone());
        (
            RoutingClient::new(transport.clone()).with_bus(bus.clone()),
            transport,
            fake,
            bus,
        )
    }

    fn observation() -> AccountObserveRequest {
        AccountObserveRequest::new("invented-event", ObserveKind::RunFinished)
            .with_admission_id("invented-admission")
    }

    fn assert_observation_health(bus: &BusSession, route_fact_stream: bool, direct: u64) {
        let health: Value = serde_json::from_str(&bus.health()).unwrap();
        assert_eq!(health["route_fact_stream"], json!(route_fact_stream));
        assert_eq!(health["observations_direct"], json!(direct));
    }

    #[tokio::test]
    async fn bus_health_starts_with_already_cached_routing_capability() {
        let (_, transport, _, bus) = fixture(Some(true));
        let client = RoutingClient::new(transport);
        client.role_describe().await.unwrap();
        assert_observation_health(&bus, false, 0);
        let _client = client.with_bus(bus.clone());
        assert_observation_health(&bus, true, 0);
    }

    #[tokio::test]
    async fn advertised_observation_is_publish_only_and_failed_publish_falls_back_in_same_attempt()
    {
        let (client, transport, fake, bus) = fixture(Some(true));
        assert_observation_health(&bus, false, 0);
        client.role_describe().await.unwrap();
        assert_observation_health(&bus, true, 0);
        let request = observation();
        assert!(matches!(
            client.account_observe(request.clone()).await.unwrap(),
            ObserveDelivery::Published {
                duplicate: false,
                ..
            }
        ));
        assert_eq!(transport.calls.lock().unwrap().len(), 1);
        assert_observation_health(&bus, true, 0);
        let published = fake.attempts.lock().unwrap()[0].clone();
        assert_eq!(
            (published.event.as_str(), published.id.as_str()),
            ("route_fact", "invented-event")
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&published.body).unwrap(),
            json!({"op":"route.account_observe", "params":request})
        );
        fake.failed.store(true, Ordering::Release);
        assert!(matches!(
            client.account_observe(request).await.unwrap(),
            ObserveDelivery::Applied(_)
        ));
        assert_eq!(
            transport.calls.lock().unwrap()[1].0,
            "route.account_observe"
        );
        assert_eq!(fake.attempts.lock().unwrap().len(), 2);
        assert_observation_health(&bus, true, 1);
    }

    #[tokio::test]
    async fn absent_or_missing_capability_sends_both_and_bus_failure_preserves_direct_retries() {
        for capability in [Some(false), None] {
            let (client, transport, fake, bus) = fixture(capability);
            client.role_describe().await.unwrap();
            assert_observation_health(&bus, false, 0);
            let request = observation();
            assert!(matches!(
                client.account_observe(request.clone()).await.unwrap(),
                ObserveDelivery::Applied(_)
            ));
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(fake.attempts.lock().unwrap().len(), 1);
            assert_observation_health(&bus, false, 1);
            fake.failed.store(true, Ordering::Release);
            transport.down.store(true, Ordering::Release);
            assert!(client.account_observe(request.clone()).await.is_err());
            assert!(client.account_observe(request.clone()).await.is_err());
            assert_observation_health(&bus, false, 3);
            transport.down.store(false, Ordering::Release);
            assert!(client.account_observe(request).await.is_ok());
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(fake.attempts.lock().unwrap().len(), 4);
            assert_observation_health(&bus, false, 4);
            let calls = transport.calls.lock().unwrap().clone();
            assert_eq!(
                calls
                    .iter()
                    .filter(|(op, _)| op == "route.account_observe")
                    .count(),
                4
            );
            assert!(calls[1..]
                .iter()
                .all(|(_, params)| params["event_id"] == "invented-event"));
            bus.shutdown().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn capability_refresh_is_bounded_and_unreachable_routing_keeps_last_answer() {
        let (client, transport, _, bus) = fixture(Some(true));
        client.role_describe().await.unwrap();
        assert_observation_health(&bus, true, 0);
        tokio::time::advance(Duration::from_secs(59)).await;
        client.refresh_capabilities().await;
        assert_eq!(transport.calls.lock().unwrap().len(), 1);
        transport.down.store(true, Ordering::Release);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(client
            .role_describe()
            .await
            .unwrap()
            .capabilities
            .iter()
            .any(|c| c == ROUTE_FACT_STREAM));
        assert_eq!(transport.calls.lock().unwrap().len(), 2);
        assert_observation_health(&bus, true, 0);
        assert!(matches!(
            client.account_observe(observation()).await.unwrap(),
            ObserveDelivery::Published { .. }
        ));
        assert_eq!(transport.calls.lock().unwrap().len(), 2);
        assert_observation_health(&bus, true, 0);
        transport.down.store(false, Ordering::Release);
        transport.describe.lock().unwrap()["capabilities"] = json!([]);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(client
            .role_describe()
            .await
            .unwrap()
            .capabilities
            .is_empty());
        assert_observation_health(&bus, false, 0);
        assert!(matches!(
            client.account_observe(observation()).await.unwrap(),
            ObserveDelivery::Applied(_)
        ));
        assert_observation_health(&bus, false, 1);
        bus.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn hung_publish_leaves_attempt_time_for_the_direct_fallback() {
        let (client, transport, fake, bus) = fixture(Some(true));
        client.role_describe().await.unwrap();
        fake.hung.store(true, Ordering::Release);
        let result = tokio::time::timeout(
            Duration::from_millis(colliculus_core::routing::REPORT_WAIT_MS),
            client.account_observe(observation()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(result, ObserveDelivery::Applied(_)));
        assert_eq!(
            transport.calls.lock().unwrap()[1].0,
            "route.account_observe"
        );
        assert!(bus.health().contains("publish_timeout"));
        assert_observation_health(&bus, true, 1);
    }
}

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
async fn a_failed_first_describe_asks_routing_again_at_once() {
    // Routing is often still starting when Colliculus starts. A failed first
    // describe must not be remembered, or startup waits a minute per failure.
    let describe = RoleDescribe::new(vec![], false);
    let transport = Arc::new(Sequence {
        calls: Mutex::default(),
        replies: Mutex::new(vec![
            Err(PeerError::Unavailable),
            Ok(reply_body(&describe).unwrap()),
            Err(PeerError::Unavailable),
        ]),
    });
    let client = RoutingClient::new(transport.clone());
    assert_eq!(
        client.role_describe().await.unwrap_err().code,
        "routing_unavailable"
    );
    assert_eq!(client.role_describe().await.unwrap(), describe);
    assert_eq!(*transport.calls.lock().unwrap(), 2);
    // Once an answer is held, calls inside the minute are served from it.
    assert_eq!(client.role_describe().await.unwrap(), describe);
    assert_eq!(*transport.calls.lock().unwrap(), 2);
}

struct Sequence {
    calls: Mutex<usize>,
    replies: Mutex<Vec<Result<Vec<u8>, PeerError>>>,
}

#[async_trait]
impl PeerTransport for Sequence {
    async fn call(&self, _method: &str, _params: Value) -> Result<Vec<u8>, PeerError> {
        *self.calls.lock().unwrap() += 1;
        self.replies.lock().unwrap().remove(0)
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
            tokio::time::advance(Duration::from_secs(60)).await;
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

/// Routing's answers without and with the reasons it adds for translated sentences.
#[test]
fn a_refusal_with_causes_is_treated_as_the_one_without() {
    use crate::{attempt::outcome, causes};
    use cortexkit_role_media::errors::check_failure;

    let recorded: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/striatum-account-causes-v1-pretag/pairs.json"
    ))
    .unwrap();
    let refused: Vec<_> = recorded["pairs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|pair| pair["frame"] == "error")
        .collect();
    assert!(!refused.is_empty());
    for pair in refused {
        let name = pair["scenario"].as_str().unwrap();
        let read = |half: &str| routing_error(PeerError::Refused(pair[half].clone()));
        let (old, mut new) = (read("before"), read("after"));

        let explained = causes::for_refusal(&new, causes::Context::default()).unwrap();
        let (own, passed_on) = explained.as_slice().split_first().unwrap();
        assert_eq!(own.code, "no_model_available", "{name}");
        let mut sent = new.detail.members["causes"].clone();
        for entry in sent.as_array_mut().unwrap() {
            entry["module"] = json!("striatum");
        }
        assert_eq!(json!(passed_on), sent, "{name}");

        // A long list must not make the failure one that a reader refuses.
        let one = new.detail.members["causes"][0].clone();
        new.detail
            .members
            .insert("causes".into(), json!(vec![one; 8]));
        let failure = outcome::refusal(new.clone());
        check_failure(&failure).unwrap();
        assert_eq!(
            json!(failure),
            json!(outcome::refusal(old.clone())),
            "{name}"
        );

        new.detail.members.remove("causes");
        assert_eq!(json!(new), json!(old), "{name}");
    }
}

struct Recorded(Value);

#[async_trait]
impl PeerTransport for Recorded {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        assert_eq!(
            json!({"method": method, "params": params}),
            self.0["request"]
        );
        let reply = &self.0["reply"];
        if reply.get("code").is_some() {
            return Err(PeerError::Refused(reply.clone()));
        }
        Ok(serde_json::to_vec(reply).unwrap())
    }
}

/// Only the grant gives another key; each refusal ends the search with the first
/// key's own answer.
#[tokio::test]
async fn routings_recorded_answers_about_another_key_are_read() {
    use colliculus_core::routing::other_key::{ask, Replacement};

    macro_rules! pair {
        ($name:literal) => {
            (
                $name,
                include_str!(concat!(
                    "../../../test-vectors/striatum-media-other-key-v1-pretag/",
                    $name,
                    ".json"
                )),
            )
        };
    }
    for (name, recorded) in [
        pair!("grant"),
        pair!("exhausted"),
        pair!("unknown"),
        pair!("invalid-limited-keys"),
        pair!("invalid-admission-id"),
    ] {
        let recorded: Value = serde_json::from_str(recorded).unwrap();
        let question: AccountForRequest =
            serde_json::from_value(recorded["request"]["params"].clone()).unwrap();
        let client = RoutingClient::new(Arc::new(Recorded(recorded)));
        let answer = ask(&client, question.clone()).await;
        assert_eq!(answer.is_some(), name == "grant", "{name}");
        if let Some(grant) = answer {
            let search = Replacement {
                current_id: "original".into(),
                limited_keys: vec!["opaque-media".into()],
                until: tokio::time::Instant::now() + std::time::Duration::from_secs(60),
                can_release: true,
                progress: None,
            };
            let valid_until = grant.pin.admission_valid_until_ms;
            assert!(search.accepts(&question, &grant, valid_until - 1));
            assert!(!search.accepts(&question, &grant, valid_until));
        }
    }
}
