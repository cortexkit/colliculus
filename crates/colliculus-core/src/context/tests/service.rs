use super::*;
use crate::clock::Clock;
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::{ContextRequest, PackPurpose},
    errors::{Refusal, RefusalClass},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

struct TestClock;
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        123
    }
}

struct State {
    names: Result<RegisteredNames, ContextInputError>,
    head: Result<Option<HeadSession>, ContextInputError>,
    summaries: Result<Vec<Summary>, ContextInputError>,
    memories: Result<Vec<String>, ContextInputError>,
    recent: Result<RecentLines, ContextInputError>,
    board: Result<Board, ContextInputError>,
    calls: Vec<String>,
    /// Holds each Magic Context read until the other one has started too.
    together: Option<Arc<tokio::sync::Barrier>>,
}

struct Inputs(Mutex<State>);

impl Inputs {
    fn new() -> Arc<Self> {
        let mut names = names();
        names.module_ids = vec!["SummaryName".into(), "MemoryName".into()];
        Arc::new(Self(Mutex::new(State {
            names: Ok(names),
            head: Ok(Some(HeadSession {
                runner_module: "runner".into(),
                harness: "harness".into(),
                session: "first".into(),
                residence_epoch: 1,
            })),
            summaries: Ok(vec![Summary {
                title: "SummaryName".into(),
                text: String::new(),
            }]),
            memories: Ok(vec!["MemoryName".into()]),
            recent: Err(ContextInputError::Unavailable),
            board: Err(ContextInputError::Unavailable),
            calls: vec![],
            together: None,
        })))
    }

    fn service(self: &Arc<Self>) -> PackContextService {
        PackContextService::new(self.clone(), Arc::new(TestClock), ContextConfig::default())
    }
}

#[async_trait]
impl ContextInputs for Inputs {
    async fn registered_names(&self) -> Result<RegisteredNames, ContextInputError> {
        let mut state = self.0.lock().unwrap();
        state.calls.push("registered".into());
        state.names.clone()
    }
    async fn locate_head(&self, agent_id: &str) -> Result<Option<HeadSession>, ContextInputError> {
        let mut state = self.0.lock().unwrap();
        state.calls.push(format!("locate:{agent_id}"));
        state.head.clone()
    }
    async fn summaries(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
        newest: Option<u32>,
    ) -> Result<Vec<Summary>, ContextInputError> {
        let (answer, together) = {
            let mut state = self.0.lock().unwrap();
            let newest = newest.map(|n| format!(":newest{n}")).unwrap_or_default();
            state.calls.push(format!(
                "summaries:{}:{budget_tokens}{newest}",
                session.session
            ));
            (state.summaries.clone(), state.together.clone())
        };
        if let Some(together) = together {
            together.wait().await;
        }
        answer
    }
    async fn recent(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
    ) -> Result<RecentLines, ContextInputError> {
        let mut state = self.0.lock().unwrap();
        state
            .calls
            .push(format!("recent:{}:{budget_tokens}", session.session));
        state.recent.clone()
    }
    async fn board(&self, agent_id: &str, call_id: &str) -> Result<Board, ContextInputError> {
        let mut state = self.0.lock().unwrap();
        state.calls.push(format!("board:{agent_id}:{call_id}"));
        state.board.clone()
    }
    async fn memories(
        &self,
        session: &HeadSession,
        purpose: &str,
        budget_tokens: u64,
    ) -> Result<Vec<String>, ContextInputError> {
        let (answer, together) = {
            let mut state = self.0.lock().unwrap();
            state.calls.push(format!(
                "memories:{}:{purpose}:{budget_tokens}",
                session.session
            ));
            (state.memories.clone(), state.together.clone())
        };
        if let Some(together) = together {
            together.wait().await;
        }
        answer
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        self.0.lock().unwrap().calls.push("shutdown".into());
        Ok(())
    }
}

fn request() -> ContextRequest {
    ContextRequest::new("agent".into(), PackPurpose::Bias)
}

#[tokio::test]
async fn admission_precedes_context_reads_and_directory_failure_is_transient() {
    let inputs = Inputs::new();
    let service = inputs.service();
    assert_eq!(
        service
            .for_agent("stranger", request())
            .await
            .unwrap_err()
            .code,
        "unknown_agent"
    );
    assert!(inputs.0.lock().unwrap().calls.is_empty());
    assert_eq!(
        service
            .for_agent(
                "reserved:callosum",
                ContextRequest::new("missing".into(), PackPurpose::Bias)
            )
            .await
            .unwrap_err()
            .code,
        "unknown_agent"
    );
    assert_eq!(inputs.0.lock().unwrap().calls, ["registered"]);
    inputs.0.lock().unwrap().names = Err(ContextInputError::Unavailable);
    let refusal = service
        .for_agent("reserved:callosum", request())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "agent_directory_unavailable");
    assert_eq!(refusal.detail.class, RefusalClass::Transient);
    assert_eq!(refusal.detail.retry_after_ms, Some(5000));
}

#[tokio::test]
async fn work_for_an_agent_gets_the_terms_that_an_app_gets_for_it() {
    let inputs = Inputs::new();
    let service = inputs.service();
    let pack = bias(
        service
            .for_agent("reserved:callosum", request())
            .await
            .unwrap(),
    );
    assert_eq!(service.spelling_hints("agent").await.unwrap(), pack.terms);
    let unknown = service.spelling_hints("missing").await.unwrap_err();
    assert_eq!(unknown.code, "unknown_agent");
}

#[tokio::test]
async fn principal_hooks_replace_owners_and_readers_without_inventing_agents() {
    let inputs = Inputs::new();
    let service = inputs.service();
    service
        .configure_principals(
            BTreeMap::from([("agent".into(), "owner".into())]),
            BTreeMap::from([("agent".into(), vec!["reader".into()])]),
        )
        .await
        .unwrap();
    for principal in ["owner", "reader"] {
        assert!(service.for_agent(principal, request()).await.is_ok());
    }
    service
        .configure_principals(
            BTreeMap::from([("missing".into(), "owner".into())]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    for principal in ["owner", "reader"] {
        assert_eq!(
            service
                .for_agent(principal, request())
                .await
                .unwrap_err()
                .code,
            "unknown_agent"
        );
    }
    assert_eq!(
        service
            .for_agent(
                "owner",
                ContextRequest::new("missing".into(), PackPurpose::Bias)
            )
            .await
            .unwrap_err()
            .code,
        "unknown_agent"
    );
}

#[tokio::test]
async fn configured_packs_are_exact_and_if_version_is_scoped_to_purpose() {
    let inputs = Inputs::new();
    let service = inputs.service();
    let bias_pack = json!({"version":"bias-v1","terms":[{"text":"Name","weight":1.0}],"prompt":"context","built_at_ms":123,"privacy":{}});
    let front_pack = json!({"version":"front-v1","persona":"helpful","memories":[],"board":{"card":"one"},"recent":["turn"],"built_at_ms":456,"privacy":{}});
    service
        .configure_pack("agent", "bias", bias_pack.clone())
        .await
        .unwrap();
    service
        .configure_pack("agent", "front", front_pack.clone())
        .await
        .unwrap();
    for (purpose, pack) in [
        (PackPurpose::Bias, bias_pack),
        (PackPurpose::Front, front_pack),
    ] {
        let req = ContextRequest::new("agent".into(), purpose);
        let full = service
            .for_agent("reserved:callosum", req.clone())
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(full).unwrap(), pack);
        let unchanged = service
            .for_agent(
                "reserved:callosum",
                req.clone()
                    .with_if_version(pack["version"].as_str().unwrap().into()),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(unchanged).unwrap(),
            json!({"unchanged":true,"version":pack["version"]})
        );
        let other_version = if purpose == PackPurpose::Bias {
            "front-v1"
        } else {
            "bias-v1"
        };
        assert_eq!(
            serde_json::to_value(
                service
                    .for_agent(
                        "reserved:callosum",
                        req.with_if_version(other_version.into())
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
            pack
        );
    }
    assert!(inputs
        .0
        .lock()
        .unwrap()
        .calls
        .iter()
        .all(|call| call == "registered"));
    assert_eq!(
        service
            .configure_pack("agent", "unknown", json!({}))
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(
        service
            .configure_pack("agent", "bias", json!({}))
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
}

#[tokio::test]
async fn pending_memories_retry_next_build_and_both_reads_use_the_new_head_and_budget() {
    let inputs = Inputs::new();
    inputs.0.lock().unwrap().memories = Err(ContextInputError::ProjectPending);
    let service = inputs.service();
    let first = bias(
        service
            .for_agent("reserved:callosum", request())
            .await
            .unwrap(),
    );
    assert_eq!(
        terms(&first),
        vec![("Agent", 1.0), ("SummaryName", 0.8), ("MemoryName", 0.4)]
    );
    {
        let mut state = inputs.0.lock().unwrap();
        state.memories = Ok(vec!["MemoryName".into()]);
        state.head.as_mut().unwrap().as_mut().unwrap().session = "moved".into();
    }
    let second = bias(
        service
            .for_agent(
                "reserved:callosum",
                request().with_if_version(first.version.clone()),
            )
            .await
            .unwrap(),
    );
    assert_eq!(
        terms(&second),
        vec![("Agent", 1.0), ("SummaryName", 0.8), ("MemoryName", 0.6)]
    );
    assert_ne!(first.version, second.version);
    assert_eq!(
        inputs.0.lock().unwrap().calls,
        [
            "registered",
            "locate:agent",
            "summaries:first:4096:newest16",
            "memories:first:bias:4096",
            "registered",
            "locate:agent",
            "summaries:moved:4096:newest16",
            "memories:moved:bias:4096",
        ]
    );
    let same = service
        .for_agent(
            "reserved:callosum",
            request().with_if_version(second.version.clone()),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(same).unwrap(),
        json!({"unchanged":true,"version":second.version})
    );
}

#[tokio::test(start_paused = true)]
async fn a_bias_pack_reads_summaries_and_memories_at_the_same_time() {
    let inputs = Inputs::new();
    inputs.0.lock().unwrap().together = Some(Arc::new(tokio::sync::Barrier::new(2)));
    let service = inputs.service();
    let answer = service.for_agent("reserved:callosum", request());
    let pack = tokio::time::timeout(std::time::Duration::from_secs(1), answer)
        .await
        .expect("one read waited for the other to end")
        .unwrap();
    assert_eq!(
        terms(&bias(pack)),
        vec![("Agent", 1.0), ("SummaryName", 0.8), ("MemoryName", 0.6)]
    );
}

#[tokio::test]
async fn refused_or_unavailable_head_discards_old_magic_context_on_fresh_and_used_services() {
    for fresh in [true, false] {
        for head in [Ok(None), Err(ContextInputError::Unavailable)] {
            let inputs = Inputs::new();
            let service = inputs.service();
            let earlier = if fresh {
                None
            } else {
                Some(
                    bias(
                        service
                            .for_agent("reserved:callosum", request())
                            .await
                            .unwrap(),
                    )
                    .version,
                )
            };
            inputs.0.lock().unwrap().head = head.clone();
            inputs.0.lock().unwrap().calls.clear();
            let pack = bias(
                service
                    .for_agent("reserved:callosum", request())
                    .await
                    .unwrap(),
            );
            assert_eq!(
                terms(&pack),
                vec![("Agent", 1.0), ("MemoryName", 0.4), ("SummaryName", 0.4)]
            );
            if let Some(earlier) = earlier {
                assert_ne!(pack.version, earlier);
            }
            assert_eq!(
                inputs.0.lock().unwrap().calls,
                ["registered", "locate:agent"]
            );
        }
    }
}

#[tokio::test]
async fn unknown_session_discards_both_reads_and_empty_memories_are_final_for_the_build() {
    for summaries_fail in [true, false] {
        let inputs = Inputs::new();
        if summaries_fail {
            inputs.0.lock().unwrap().summaries = Err(ContextInputError::UnknownSession);
        } else {
            inputs.0.lock().unwrap().memories = Err(ContextInputError::UnknownSession);
        }
        let pack = bias(
            inputs
                .service()
                .for_agent("reserved:callosum", request())
                .await
                .unwrap(),
        );
        assert!(pack
            .terms
            .iter()
            .all(|term| term.weight == 1.0 || term.weight == 0.4));
    }
    let inputs = Inputs::new();
    inputs.0.lock().unwrap().memories = Ok(vec![]);
    let pack = bias(
        inputs
            .service()
            .for_agent("reserved:callosum", request())
            .await
            .unwrap(),
    );
    assert_eq!(
        terms(&pack),
        vec![("Agent", 1.0), ("SummaryName", 0.8), ("MemoryName", 0.4)]
    );
    assert_eq!(inputs.0.lock().unwrap().calls.len(), 4);
}

#[tokio::test]
async fn shutdown_joins_input_ownership_once_and_prevents_further_builds() {
    let inputs = Inputs::new();
    let service = inputs.service();
    service.shutdown().await.unwrap();
    service.shutdown().await.unwrap();
    assert_eq!(
        service
            .for_agent("reserved:callosum", request())
            .await
            .unwrap_err()
            .code,
        "context_unavailable"
    );
    assert_eq!(inputs.0.lock().unwrap().calls, ["shutdown"]);
}

#[tokio::test]
async fn front_pack_for_a_call_reads_every_part_and_leaves_out_each_failed_one() {
    use crate::context::{Board, RecentLines};
    use cortexkit_role_media::bias::ContextAnswer;
    let inputs = Inputs::new();
    let service = inputs.service();
    {
        let mut state = inputs.0.lock().unwrap();
        state.summaries = Ok(vec![Summary {
            title: "Parser".into(),
            text: "## 5-6 · Parser\nFixed it.".into(),
        }]);
        state.recent = Ok(RecentLines {
            text: "[5-6] A: Fixed.\n[7] U: Thanks.".into(),
            from_message: Some(5),
            through_message: Some(7),
            tokens: 9,
            summarized_through: Some(6),
            cut: false,
        });
        state.board = Ok(Board {
            board_seq: 3,
            lanes: vec![],
        });
    }
    // The entry the call was checked against names the agent: nothing here
    // reads the directory again.
    let called = RegisteredAgent {
        agent_id: "agent".into(),
        display_name: "Called Agent".into(),
        workspace_id: None,
    };
    let front = |answer: ContextAnswer| match answer {
        ContextAnswer::Front(pack) => pack,
        _ => panic!("expected front pack"),
    };
    let pack = front(
        service
            .front_for_call("reserved:callosum", &called, "invented-call")
            .await
            .unwrap(),
    );
    assert_eq!(
        pack.recent,
        json!({"summaries":["## 5-6 · Parser\nFixed it."],"lines":"[7] U: Thanks.",
               "through_message":7,"summarized_through":6})
    );
    assert_eq!(pack.board, json!({"board_seq":3,"lanes":[]}));
    let mut calls = inputs.0.lock().unwrap().calls.clone();
    calls.sort();
    assert_eq!(
        calls,
        [
            "board:agent:invented-call",
            "locate:agent",
            "recent:first:10000",
            "summaries:first:8192:newest4",
        ]
    );
    // Without a call there is no lease to admit a board read.
    inputs.0.lock().unwrap().calls.clear();
    let pack = front(
        service
            .for_agent(
                "reserved:callosum",
                ContextRequest::new("agent".into(), PackPurpose::Front),
            )
            .await
            .unwrap(),
    );
    assert_eq!(pack.board, json!({}));
    assert_eq!(pack.recent["through_message"], 7);
    assert!(!inputs
        .0
        .lock()
        .unwrap()
        .calls
        .iter()
        .any(|call| call.starts_with("board")));
    // Each refused or failed part is left out; the pack still builds.
    for (summaries, recent, board) in [
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        {
            let mut state = inputs.0.lock().unwrap();
            state.summaries = if summaries {
                Err(ContextInputError::UnknownSession)
            } else {
                Ok(vec![])
            };
            state.recent = if recent {
                Err(ContextInputError::Transient {
                    retry_after_ms: Some(2000),
                })
            } else {
                Ok(RecentLines::default())
            };
            state.board = if board {
                Err(ContextInputError::Unavailable)
            } else {
                Ok(Board::default())
            };
        }
        let pack = front(
            service
                .front_for_call("reserved:callosum", &called, "invented-call")
                .await
                .unwrap(),
        );
        assert_eq!(pack.recent.get("summaries").is_none(), summaries);
        assert_eq!(pack.recent.get("lines").is_none(), recent);
        assert_eq!(pack.board == json!({}), board);
    }
    inputs.0.lock().unwrap().head = Ok(None);
    let pack = front(
        service
            .front_for_call("reserved:callosum", &called, "invented-call")
            .await
            .unwrap(),
    );
    assert_eq!(pack.recent, json!({}));
    assert_eq!(pack.persona, "Called Agent");
}
