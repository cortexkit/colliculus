use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};

use async_trait::async_trait;
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use cortexkit_role_routing::{describe::RoleDescribe, wire::reply_body};
use serde_json::{json, Value};

use super::super::{PeerError, PeerTransport, RoutingClient};

#[derive(Debug, Clone, Copy, Default)]
pub enum FailureObservationBehavior {
    #[default]
    Answer,
    Refuse,
    NeverAnswer,
}

#[derive(Clone)]
pub struct RoutingPeerFake {
    peer: RecordingRoutingPeer,
    config: Arc<Mutex<(bool, FailureObservationBehavior)>>,
    success: Arc<Mutex<(bool, FailureObservationBehavior)>>,
    fact_stream: Arc<AtomicBool>,
    admission_refusal: Arc<Mutex<Option<Value>>>,
    other_key: Arc<AtomicBool>,
    other_pins: Arc<Mutex<Vec<Value>>>,
    unused_admissions: Arc<Mutex<Vec<String>>>,
    exchanges: Arc<Mutex<Vec<Value>>>,
    measurements: Arc<Mutex<(bool, FailureObservationBehavior)>>,
    measurement_started: Arc<tokio::sync::Notify>,
    measurement_finished: Arc<tokio::sync::Notify>,
    measurements_pending: Arc<AtomicUsize>,
}

impl RoutingPeerFake {
    pub fn new(peer: RecordingRoutingPeer) -> Self {
        Self {
            peer,
            config: Arc::new(Mutex::new((true, FailureObservationBehavior::Answer))),
            success: Arc::new(Mutex::new((false, FailureObservationBehavior::Answer))),
            fact_stream: Arc::default(),
            admission_refusal: Arc::default(),
            other_key: Arc::default(),
            other_pins: Arc::default(),
            unused_admissions: Arc::default(),
            exchanges: Arc::default(),
            measurements: Arc::new(Mutex::new((false, FailureObservationBehavior::Answer))),
            measurement_started: Arc::default(),
            measurement_finished: Arc::default(),
            measurements_pending: Arc::default(),
        }
    }
    pub fn peer(&self) -> &RecordingRoutingPeer {
        &self.peer
    }
    pub fn client(&self) -> RoutingClient {
        RoutingClient::new(Arc::new(self.clone()))
    }
    pub fn declare_observations(&self, enabled: bool) {
        self.config.lock().unwrap().0 = enabled;
    }
    pub fn failure_observations(&self, behavior: FailureObservationBehavior) {
        self.config.lock().unwrap().1 = behavior;
    }
    pub fn success_observations(&self, enabled: bool, behavior: FailureObservationBehavior) {
        *self.success.lock().unwrap() = (enabled, behavior);
    }
    pub fn declare_fact_stream(&self) {
        self.fact_stream.store(true, Ordering::Release);
    }
    pub fn refuse_admissions(&self, refusal: Value) {
        *self.admission_refusal.lock().unwrap() = Some(refusal);
    }
    pub fn offer_other_key(&self) {
        self.other_key.store(true, Ordering::Release);
    }
    pub fn unused_admissions(&self) -> Vec<String> {
        self.unused_admissions.lock().unwrap().clone()
    }
    /// Every request that changes or reports an admission, with its answer, in
    /// the order in which they were asked.
    pub fn exchanges(&self) -> Vec<Value> {
        self.exchanges.lock().unwrap().clone()
    }
    pub fn declare_engine_measurements(&self, enabled: bool) {
        self.measurements.lock().unwrap().0 = enabled;
    }
    pub fn engine_measurements(&self, behavior: FailureObservationBehavior) {
        self.measurements.lock().unwrap().1 = behavior;
    }
    pub async fn measurement_started(&self) {
        self.measurement_started.notified().await;
    }
    pub fn measurements_pending(&self) -> usize {
        self.measurements_pending.load(Ordering::Acquire)
    }
    pub async fn measurement_finished(&self) {
        self.measurement_finished.notified().await;
    }
}

struct PendingMeasurement(Arc<AtomicUsize>, Arc<tokio::sync::Notify>);
impl Drop for PendingMeasurement {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
        self.1.notify_one();
    }
}

#[async_trait]
impl PeerTransport for RoutingPeerFake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let request = json!({"method": method, "params": params});
        let index = method.starts_with("route.account_").then(|| {
            let mut exchanges = self.exchanges.lock().unwrap();
            exchanges.push(json!({ "request": request }));
            exchanges.len() - 1
        });
        let answer = self.answer(method, params).await;
        if let Some(index) = index {
            let shown = match &answer {
                Ok(body) => serde_json::from_slice(body).unwrap_or(Value::Null),
                Err(PeerError::Refused(refusal)) => json!({ "error": refusal }),
                Err(_) => Value::Null,
            };
            self.exchanges.lock().unwrap()[index]["answer"] = shown;
        }
        answer
    }
}

impl RoutingPeerFake {
    async fn answer(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let (declared, behavior) = *self.config.lock().unwrap();
        let (success, success_behavior) = *self.success.lock().unwrap();
        let (measurements, measurement_behavior) = *self.measurements.lock().unwrap();
        if method == "role.describe" {
            let mut describe = RoleDescribe::new(vec![], false);
            if self.other_key.load(Ordering::Acquire) {
                describe = describe
                    .with_capability("select_kind")
                    .with_capability("select_media")
                    .with_capability("media_other_key")
                    .with_capability("account_release");
                describe.ops.push("route.account_release".into());
            }
            if success {
                describe = describe.with_capability("account_observe_success");
            }
            if self.fact_stream.load(Ordering::Acquire) {
                describe = describe.with_capability("route_fact_stream");
            }
            if declared {
                describe = describe
                    .with_capability("observe_backoff")
                    .with_capability("observe_credential_refused");
            }
            if measurements {
                describe = describe
                    .with_capability("select_engine")
                    .with_capability("engine_reports")
                    .with_capability("engine_evals");
                describe.ops.extend(
                    [
                        "route.select_engine",
                        "route.engine_report",
                        "route.engine_eval",
                    ]
                    .map(String::from),
                );
            }
            return reply_body(&describe).map_err(|_| PeerError::InvalidReply);
        }
        if method == "route.account_release" && self.other_key.load(Ordering::Acquire) {
            use cortexkit_role_routing::account_release::AccountReleaseAnswer;
            let id = params["admission_id"].as_str().unwrap();
            self.unused_admissions.lock().unwrap().push(id.into());
            return reply_body(
                &AccountReleaseAnswer::new(id)
                    .with_state("active")
                    .with_lease_ended(),
            )
            .map_err(|_| PeerError::InvalidReply);
        }
        // Even refused and unanswered observations reach the recording peer, so retries stay visible.
        let result = self.peer.call(method, params.clone());
        if method == "route.account_for" {
            if let Some(refusal) = self.admission_refusal.lock().unwrap().clone() {
                return Err(PeerError::Refused(refusal));
            }
            let replacing =
                self.other_key.load(Ordering::Acquire) && params["other_key"].is_object();
            let renewing_replacement = params["mode"] == "renew"
                && self
                    .other_pins
                    .lock()
                    .unwrap()
                    .contains(&params["expected_pin"]);
            if replacing {
                let excluded = params["other_key"]["limited_keys"].as_array().unwrap();
                if excluded.contains(&json!("second-reference")) {
                    return Err(PeerError::Refused(
                        json!({"code":"no_other_key","detail":{"keys_exhausted":true}}),
                    ));
                }
            }
            if replacing || renewing_replacement {
                let mut answer = result.map_err(|_| PeerError::InvalidReply)?;
                answer["account"]["credential_id"] = json!("second-reference");
                self.other_pins.lock().unwrap().push(json!({
                    "id": answer["pin"]["id"],
                    "generation": answer["pin"]["generation"],
                }));
                return reply_body(&answer).map_err(|_| PeerError::InvalidReply);
            }
        }
        if method == "route.account_observe" && params["attempt_outcome"].is_object() {
            if !success || matches!(success_behavior, FailureObservationBehavior::Refuse) {
                return Err(PeerError::Refused(json!({"code":"invalid_request"})));
            }
            if matches!(success_behavior, FailureObservationBehavior::NeverAnswer) {
                return std::future::pending().await;
            }
            return reply_body(&json!({"observation":{"id":"invented-success","duplicate":false,"bound":true,"effects":[]}}))
                .map_err(|_| PeerError::InvalidReply);
        }
        if matches!(method, "route.engine_report" | "route.engine_eval") {
            self.measurements_pending.fetch_add(1, Ordering::AcqRel);
            let _pending = PendingMeasurement(
                self.measurements_pending.clone(),
                self.measurement_finished.clone(),
            );
            self.measurement_started.notify_one();
            if !measurements || matches!(measurement_behavior, FailureObservationBehavior::Refuse) {
                return Err(PeerError::Refused(json!({"code":"invalid_request"})));
            }
            if matches!(
                measurement_behavior,
                FailureObservationBehavior::NeverAnswer
            ) {
                return std::future::pending().await;
            }
            return reply_body(&json!({})).map_err(|_| PeerError::InvalidReply);
        }
        let failure_observation = method == "route.account_observe"
            && matches!(
                params["kind"].as_str(),
                Some("transient_backoff" | "credential_refused")
            );
        if failure_observation {
            if !declared || matches!(behavior, FailureObservationBehavior::Refuse) {
                return Err(PeerError::Refused(
                    json!({"code":"invalid_request", "message":"fixture refusal", "detail":{}}),
                ));
            }
            if matches!(behavior, FailureObservationBehavior::NeverAnswer) {
                return std::future::pending().await;
            }
        }
        let answer = result.map_err(|error| {
            error
                .refusal
                .map(PeerError::Refused)
                .unwrap_or(PeerError::Unavailable)
        })?;
        reply_body(&answer).map_err(|_| PeerError::InvalidReply)
    }
}
