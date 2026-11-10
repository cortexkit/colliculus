use std::sync::{Arc, Mutex};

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
}

impl RoutingPeerFake {
    pub fn new(peer: RecordingRoutingPeer) -> Self {
        Self {
            peer,
            config: Arc::new(Mutex::new((true, FailureObservationBehavior::Answer))),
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
}

#[async_trait]
impl PeerTransport for RoutingPeerFake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let (declared, behavior) = *self.config.lock().unwrap();
        if method == "role.describe" {
            let mut describe = RoleDescribe::new(vec![], false);
            if declared {
                describe = describe
                    .with_capability("observe_backoff")
                    .with_capability("observe_credential_refused");
            }
            return reply_body(&describe).map_err(|_| PeerError::InvalidReply);
        }
        // Even refused and unanswered observations reach the recording peer, so retries stay visible.
        let result = self.peer.call(method, params.clone());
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
