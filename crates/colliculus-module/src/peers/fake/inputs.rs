use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use serde_json::{json, Value};

use super::super::{ContextInputs, PeerError};

#[derive(Debug, Clone, PartialEq)]
pub struct InputCall {
    pub method: String,
    pub params: Value,
}

#[derive(Default)]
struct State {
    calls: Vec<InputCall>,
    replies: BTreeMap<String, VecDeque<Result<Value, PeerError>>>,
}

#[derive(Clone, Default)]
pub struct RecordingContextInputs(Arc<Mutex<State>>);

impl RecordingContextInputs {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn script(&self, method: &str, replies: Vec<Result<Value, PeerError>>) {
        self.0
            .lock()
            .unwrap()
            .replies
            .insert(method.into(), replies.into());
    }
    pub fn calls(&self) -> Vec<InputCall> {
        self.0.lock().unwrap().calls.clone()
    }
    fn read(&self, method: &str, params: Value) -> Result<Value, PeerError> {
        let mut state = self.0.lock().unwrap();
        state.calls.push(InputCall {
            method: method.into(),
            params,
        });
        state
            .replies
            .get_mut(method)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Err(PeerError::Unavailable))
    }
}

#[async_trait]
impl ContextInputs for RecordingContextInputs {
    async fn fleet_identity(&self, params: Value) -> Result<Value, PeerError> {
        self.read("agent.fleet_identity", params)
    }
    async fn enumerate(&self, params: Value) -> Result<Value, PeerError> {
        self.read("enumerate", params)
    }
    async fn runner_head_locate(&self, params: Value) -> Result<Value, PeerError> {
        self.read("runner_head.locate", params)
    }
    async fn head_reader_end(&self, params: Value) -> Result<Value, PeerError> {
        self.read("head_reader.end", params)
    }
    async fn memories(&self, params: Value) -> Result<Value, PeerError> {
        self.read("context.memories", params)
    }
    async fn summaries(&self, params: Value) -> Result<Value, PeerError> {
        self.read("context.summaries", params)
    }
    async fn recent(&self, params: Value) -> Result<Value, PeerError> {
        self.read("context.recent", params)
    }
    async fn head_reader_board(&self, params: Value) -> Result<Value, PeerError> {
        self.read("head_reader.board", params)
    }
    async fn catalog_list(&self) -> Result<Value, PeerError> {
        self.read("catalog_list", json!({}))
    }
}

#[async_trait]
impl crate::peers::UsageCatalogInputs for RecordingContextInputs {
    async fn supervisor_list(&self) -> Result<Value, PeerError> {
        self.read("supervisor_list", json!({}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn each_context_seam_records_parameters_and_consumes_its_script() {
        let fake = RecordingContextInputs::new();
        let methods = [
            "agent.fleet_identity",
            "enumerate",
            "runner_head.locate",
            "context.memories",
            "context.summaries",
            "catalog_list",
        ];
        for method in methods {
            fake.script(
                method,
                vec![Ok(json!({"from":method})), Err(PeerError::Unavailable)],
            );
        }
        let params = json!({"agent_id":"fixture-agent", "budget_tokens":4096});
        assert_eq!(
            fake.fleet_identity(params.clone()).await.unwrap()["from"],
            methods[0]
        );
        assert_eq!(
            fake.enumerate(params.clone()).await.unwrap()["from"],
            methods[1]
        );
        assert_eq!(
            fake.runner_head_locate(params.clone()).await.unwrap()["from"],
            methods[2]
        );
        assert_eq!(
            fake.memories(params.clone()).await.unwrap()["from"],
            methods[3]
        );
        assert_eq!(
            fake.summaries(params.clone()).await.unwrap()["from"],
            methods[4]
        );
        assert_eq!(fake.catalog_list().await.unwrap()["from"], methods[5]);
        let calls = fake.calls();
        for (index, method) in methods.into_iter().enumerate() {
            assert_eq!(
                calls[index],
                InputCall {
                    method: method.into(),
                    params: if index == 5 {
                        json!({})
                    } else {
                        params.clone()
                    }
                }
            );
        }
        assert!(matches!(
            fake.memories(params).await,
            Err(PeerError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn core_lease_end_uses_the_existing_context_script_and_keeps_failures() {
        let fake = RecordingContextInputs::new();
        fake.script(
            "head_reader.end",
            vec![Ok(json!({"ended":true})), Err(PeerError::Unavailable)],
        );
        let params = json!({"agent_id":"invented-agent", "purpose":"voice_front"});
        assert_eq!(
            fake.head_reader_end(params.clone()).await.unwrap(),
            json!({"ended":true})
        );
        assert!(matches!(
            fake.head_reader_end(params.clone()).await,
            Err(PeerError::Unavailable)
        ));
        assert!(fake
            .calls()
            .iter()
            .all(|call| call.method == "head_reader.end" && call.params == params));
    }
}
