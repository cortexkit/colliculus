//! What a live call needs from its agent's head session: a fork for quick
//! questions, the context the voice starts with, and the head-reader lease.

use super::*;
use crate::peers::{
    runner::{RunnerClient, RunnerError},
    PeerError,
};
use colliculus_core::context::{ContextInputs, ContextService, HeadSession};
use cortexkit_role_media::bias::{ContextAnswer, FrontPack};

type RunnerFactory = dyn Fn(&HeadSession) -> RunnerClient + Send + Sync;

/// The same directory, context service and session-bound runner client used by live peers.
#[derive(Clone)]
pub struct VoiceFrontInputs {
    pub directory: Arc<dyn ContextInputs>,
    pub context: Arc<dyn ContextService>,
    pub runner: Arc<RunnerFactory>,
    pub leases: Arc<dyn crate::peers::ContextInputs>,
    pub notice_display: Arc<dyn crate::peers::PeerTransport>,
}

#[derive(Clone)]
pub(super) struct Fork {
    pub id: String,
    pub target: HeadSession,
    // The client is bound to the target at prepare, even if the head later moves.
    pub runner: RunnerClient,
    pub description: crate::peers::runner::RunnerDescription,
    /// What the call's instructions hold, so later reads append only what is newer.
    pub tail: Tail,
    pub agent: String,
}

/// How far the voice's context reaches into its agent's session and board.
#[derive(Clone, Default, PartialEq)]
pub(super) struct Tail {
    /// The head session the chunk lines were read from; message numbers
    /// compare only within one session.
    pub session: Option<HeadSession>,
    pub through: Option<u64>,
    pub board_seq: Option<u64>,
}

impl Fork {
    pub fn record(&self) -> ForkRecord {
        ForkRecord {
            fork_id: self.id.clone(),
            target: self.target.clone(),
        }
    }
}

impl Calls {
    pub(super) async fn end_lease(&self, agent: &str, call: &str) {
        if let Some(front) = &self.front {
            // The head-lease service ignores stale call identities, so a late end cannot end a redial.
            let result = tokio::time::timeout(
                self.timeout(),
                front.leases.head_reader_end(
                    serde_json::json!({"agent_id":agent,"purpose":"voice_front","call_id":call}),
                ),
            )
            .await;
            let outcome = match &result {
                Ok(Ok(value)) => {
                    let reply = value.get("result").unwrap_or(value);
                    if reply.get("outcome").and_then(serde_json::Value::as_str)
                        == Some("not_current_call")
                    {
                        "not_current_call"
                    } else if reply.get("ended").is_some() {
                        "ended"
                    } else {
                        "unexpected_reply"
                    }
                }
                Ok(Err(_)) => "peer_failed",
                Err(_) => "timeout",
            };
            tracing::info!(call_id = call, agent_id = agent, outcome, "voice lease end");
        }
    }

    pub(super) async fn prepare_fork(&self, agent: &str) -> Result<Fork, Refusal> {
        let inputs = self
            .front
            .as_ref()
            .ok_or_else(|| front_unavailable("no_head"))?;
        let head = tokio::time::timeout(self.timeout(), inputs.directory.locate_head(agent))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?
            .ok_or_else(|| front_unavailable("no_head"))?;
        let runner = (inputs.runner)(&head);
        let description = runner.describe().await.map_err(|_| unavailable())?;
        if !description.declares(cortexkit_role_llm_runner::capabilities::FORK_ANSWER) {
            return Err(front_unavailable("fork_unsupported"));
        }
        let prepared = runner.fork_prepare().await.map_err(|error| match error {
            RunnerError::Peer(PeerError::Refused(_)) => {
                let code = error.refusal_code().unwrap_or("");
                // The caller only sees the reason; keep the runner's own code in the
                // log, since it is what says why the head can't be forked.
                tracing::warn!(
                    agent_id = agent,
                    runner_code = code,
                    "voice fork prepare refused by the runner"
                );
                // A head that declares forks may still be unable to fork in its
                // current state; the runner then says `fork_unsupported`. Pass that
                // on, so the person isn't told to wait for a reply that won't help.
                front_unavailable(if code == "fork_unsupported" {
                    "fork_unsupported"
                } else {
                    "fork_refused"
                })
            }
            _ => unavailable(),
        })?;
        Ok(Fork {
            id: prepared.fork_id,
            target: head,
            runner,
            description,
            tail: Tail::default(),
            agent: agent.to_owned(),
        })
    }

    pub(super) async fn front_context(
        &self,
        principal: &str,
        agent_id: &str,
        call_id: &str,
    ) -> Result<(FrontPack, String), Refusal> {
        let inputs = self.front.as_ref().ok_or_else(unavailable)?;
        let pack = inputs
            .context
            .front_for_call(principal, agent_id, call_id)
            .await
            .map_err(|_| unavailable())?;
        let ContextAnswer::Front(pack) = pack else {
            return Err(unavailable());
        };
        let names = inputs
            .directory
            .registered_names()
            .await
            .map_err(|_| unavailable())?;
        let agent = names
            .agents
            .into_iter()
            .find(|agent| agent.agent_id == agent_id && !agent.display_name.is_empty())
            .map_or_else(|| agent_id.to_owned(), |agent| agent.display_name);
        Ok((pack, agent))
    }

    pub(super) async fn end_fork(&self, fork: Option<Fork>) {
        if let Some(fork) = fork {
            let result = fork.runner.fork_end(&fork.id).await;
            tracing::info!(
                agent_id = fork.agent,
                fork_id = fork.id,
                outcome = result
                    .as_ref()
                    .err()
                    .map(RunnerError::kind)
                    .unwrap_or("ended"),
                "voice fork end"
            );
        }
    }
}

fn front_unavailable(reason: &str) -> Refusal {
    let mut error = permanent("front_unavailable");
    error.detail.members.insert("reason".into(), reason.into());
    error
}
