//! What a live call needs from its agent's head session: a fork for quick
//! questions, the context the voice starts with, and the head-reader lease.

use super::{call_fork::Turns, *};
use crate::peers::{
    runner::{RunnerClient, RunnerDescription, RunnerError},
    PeerError,
};
use colliculus_core::context::{ContextInputs, ContextService, HeadSession, RegisteredAgent};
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

/// An agent's head session and the runner that serves it.
#[derive(Clone)]
pub(super) struct Head {
    pub target: HeadSession,
    // The client is bound to the target, even if the agent's head later moves.
    pub runner: RunnerClient,
    pub description: RunnerDescription,
    pub agent: String,
}

#[derive(Clone)]
pub(super) struct Fork {
    pub id: String,
    /// The session it was prepared in.
    pub head: Head,
    /// What the call's instructions hold, so later reads append only what is newer.
    pub tail: Tail,
    pub turns: Arc<Turns>,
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
            target: self.head.target.clone(),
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

    /// Does `work` with permission to send into the agent's session after the
    /// call's own permission is over. Reading the agent's board for the call
    /// grants it, as at the call's start, and it is given back afterwards. `None`
    /// when it was refused, and then nothing was done. An agent has one lease at a
    /// time, so while a newer call holds it, the newer call's lease is used and
    /// left alone.
    pub(super) async fn with_permission<T>(
        &self,
        agent: &str,
        call: &str,
        work: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        let front = self.front.as_ref()?;
        if self.on_a_call(agent) {
            return Some(work.await);
        }
        let granted = front.directory.board(agent, call);
        let granted = tokio::time::timeout(self.timeout(), granted).await;
        if !matches!(granted, Ok(Ok(_))) {
            return None;
        }
        let result = work.await;
        self.end_lease(agent, call).await;
        Some(result)
    }

    /// Whether a call with this agent is running or being set up.
    fn on_a_call(&self, agent: &str) -> bool {
        // One lock at a time: other code takes these in an order of its own.
        let pending = self.gemini_pending.lock().unwrap();
        let mut found = pending.values().any(|call| call.fork.head.agent == agent);
        drop(pending);
        let gemini = self.gemini_live.lock().unwrap();
        found |= gemini.values().any(|call| call.fork.agent == agent);
        drop(gemini);
        let openai = self.openai_live.lock().unwrap();
        found | openai.values().any(|call| call.fork.agent == agent)
    }

    pub(super) async fn locate_head(&self, agent: &str) -> Result<HeadSession, Refusal> {
        let inputs = self
            .front
            .as_ref()
            .ok_or_else(|| front_unavailable("no_head"))?;
        tokio::time::timeout(self.timeout(), inputs.directory.locate_head(agent))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?
            .ok_or_else(|| front_unavailable("no_head"))
    }

    pub(super) async fn describe_head(
        &self,
        agent: &str,
        target: HeadSession,
    ) -> Result<Head, Refusal> {
        let inputs = self
            .front
            .as_ref()
            .ok_or_else(|| front_unavailable("no_head"))?;
        let runner = (inputs.runner)(&target);
        let description = runner.describe().await.map_err(|_| unavailable())?;
        Ok(Head {
            target,
            runner,
            description,
            agent: agent.to_owned(),
        })
    }

    pub(super) async fn prepare_fork(&self, agent: &str) -> Result<Fork, Refusal> {
        let target = self.locate_head(agent).await?;
        self.prepare_fork_at(agent, target).await
    }

    pub(super) async fn prepare_fork_at(
        &self,
        agent: &str,
        target: HeadSession,
    ) -> Result<Fork, Refusal> {
        let head = self.describe_head(agent, target).await?;
        if !head
            .description
            .declares(cortexkit_role_llm_runner::capabilities::FORK_ANSWER)
        {
            return Err(front_unavailable("fork_unsupported"));
        }
        // Watched from before the runner takes its copy, so a turn that ends
        // meanwhile counts as newer than the fork.
        let turns = self.watch_turns(&head.target);
        let prepared = head
            .runner
            .fork_prepare()
            .await
            .map_err(|error| match error {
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
            head,
            tail: Tail::default(),
            turns,
        })
    }

    /// The call's context, and the agent's name as that context gives it.
    pub(super) async fn front_context(
        &self,
        principal: &str,
        agent: &RegisteredAgent,
        call_id: &str,
    ) -> Result<(FrontPack, String), Refusal> {
        let inputs = self.front.as_ref().ok_or_else(unavailable)?;
        let pack = inputs
            .context
            .front_for_call(principal, agent, call_id)
            .await
            .map_err(|_| unavailable())?;
        let ContextAnswer::Front(pack) = pack else {
            return Err(unavailable());
        };
        let name = if pack.persona.is_empty() {
            agent.agent_id.clone()
        } else {
            pack.persona.clone()
        };
        Ok((pack, name))
    }

    pub(super) async fn end_fork(&self, fork: Option<Fork>) {
        if let Some(fork) = fork {
            let result = fork.head.runner.fork_end(&fork.id).await;
            tracing::info!(
                agent_id = fork.head.agent,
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

    /// Ends a fork from a call's record. True once the runner no longer has it.
    pub(super) async fn end_recorded_fork(&self, fork: &ForkRecord) -> bool {
        let Some(front) = &self.front else {
            return false;
        };
        let runner = (front.runner)(&fork.target);
        match tokio::time::timeout(self.timeout(), runner.fork_end(&fork.fork_id)).await {
            Ok(Ok(_)) => true,
            // The runner may have accepted the end before a crash.
            Ok(Err(error)) => matches!(error.kind(), "fork_ended" | "unknown_fork"),
            Err(_) => false,
        }
    }
}

fn front_unavailable(reason: &str) -> Refusal {
    let mut error = permanent("front_unavailable");
    error.detail.members.insert("reason".into(), reason.into());
    error
}
