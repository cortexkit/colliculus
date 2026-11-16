use super::*;
use colliculus_module::peers::{ContextInputs, PeerError};
use cortexkit_agent_identity::{
    AgentFleetIdentityReply, FleetAgentIdentity, FleetAgentRole, FleetWorkspace, Outcome, Presence,
};
use cortexkit_role_media_conformance::subject::Agent;

pub struct HarnessInputs {
    pub recording: RecordingContextInputs,
    fleet: RwLock<Value>,
    fleet_call: tokio::sync::Mutex<()>,
}

impl HarnessInputs {
    pub fn new(recording: RecordingContextInputs) -> Self {
        let inputs = Self {
            recording,
            fleet: RwLock::new(Value::Null),
            fleet_call: tokio::sync::Mutex::new(()),
        };
        inputs.configure_agents(&[]);
        inputs
    }

    pub fn configure_agents(&self, agents: &[Agent]) {
        let agents = agents
            .iter()
            .map(|agent| {
                FleetAgentIdentity::new(
                    agent.agent_id.clone(),
                    agent.agent_id.clone(),
                    "fixture".into(),
                    vec![],
                    FleetAgentRole::Assistant,
                    Presence::Missing,
                    Presence::Missing,
                    Presence::Present(FleetWorkspace::new(
                        "fixture-workspace".into(),
                        "Fixture workspace".into(),
                    )),
                )
            })
            .collect();
        let reply = AgentFleetIdentityReply::new(
            1,
            "fixture-incarnation".into(),
            0,
            "fixture-fleet-cache".into(),
            false,
            Presence::Present(agents),
        );
        *self.fleet.write().unwrap() =
            serde_json::to_value(Outcome::success(reply)).expect("fleet identity encoding");
    }
}

#[async_trait]
impl ContextInputs for HarnessInputs {
    async fn fleet_identity(&self, params: Value) -> Result<Value, PeerError> {
        let _call = self.fleet_call.lock().await;
        // Fleet identity is a live directory, not a one-use scripted response.
        self.recording.script(
            "agent.fleet_identity",
            vec![Ok(self.fleet.read().unwrap().clone())],
        );
        self.recording.fleet_identity(params).await
    }
    async fn enumerate(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.enumerate(params).await
    }
    async fn runner_head_locate(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.runner_head_locate(params).await
    }
    async fn head_reader_end(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.head_reader_end(params).await
    }
    async fn memories(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.memories(params).await
    }
    async fn summaries(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.summaries(params).await
    }
    async fn recent(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.recent(params).await
    }
    async fn head_reader_board(&self, params: Value) -> Result<Value, PeerError> {
        self.recording.head_reader_board(params).await
    }
    async fn catalog_list(&self) -> Result<Value, PeerError> {
        self.recording.catalog_list().await
    }
}
