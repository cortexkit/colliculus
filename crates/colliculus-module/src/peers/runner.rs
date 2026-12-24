//! Session-bound `llm-runner/v1` management client.
//!
//! Client tests use `cortexkit-role-llm-runner-conformance` for management
//! envelopes and wire types; its `run_suite` tests runners, not consumers.
//! Contract line references below use `cortexkit-role-llm-runner` 0.8.54's
//! `CONTRACT.md` from the crates.io registry source.
//!
//! # Contract checks and runtime obligations
//!
//! * Accepted sends survive sender removal (6893–6896). Missing or lapsed
//!   sender admission is `scope_owner_mismatch` (5016–5023); a named sender
//!   without `idle_start` gets `invalid_params {field: "delivery"}` (5024–5029).
//! * Same-id, same-payload sends return the current receipt, not a second
//!   delivery (3265–3277). The contract does **not** order every possible
//!   refusal behind replay lookup. After an ambiguous retry refusal, read
//!   `session.send_status`: follow a returned state; `unknown_send` means no
//!   record for this caller (5391–5395), permitting a new id. Any other outcome
//!   keeps the turns claimed. For a lapsed lease, the runtime retries the same
//!   send id every 5 s for up to 2 minutes. Never infer nonacceptance from
//!   another refusal alone.
//! * Send ids and prompts are strings with no role byte/character cap
//!   (`send::SendRequest`); the prompt must be nonempty (3219–3233). An 80,000
//!   byte prompt and `-end`/`-r2` ids decode without truncation in the tests.
//!   This checks role wire support, not a real runner's host capacity.
//!   Media 0.1.9 `src/handoff.rs:45–54` hashes only principal and call id;
//!   the numbered suffix is outside the hash. Media exports no end-id helper.
//! * Send status reports a send's state (5381–5388). A delivered steer's
//!   `run_id` requires `run_ops` (3493–3504). Run end and the error class,
//!   including `handover_failed`, come from `run.status` (2257–2302).
//!   Plan readers may call `run.status` (6342–6347); no extra grant is assumed.
//!   Discovery records `run_ops` and `run_status`; this client offers the
//!   operation only with both. Runtime admission policy belongs to the caller.
//!   Without `run_ops` or a reply's `run_id`, follow only until delivered,
//!   prepare the next fork on the next ask, and resend only retryable
//!   `not_delivered`, never `host_refused` or an unobservable `handover_failed`
//!   run end. A `host_refused` send is final regardless of its cause.
//! * An in-flight same-`ask_id` retry is `fork_busy`, not an answer
//!   (6417–6424). The call runtime must retry that already-sent id every 1 s
//!   until its 45 s client deadline, then answer the tool as failed. There is
//!   no runner cancellation or completion bound: `fork_end` lets an in-flight
//!   ask finish and expiry waits for it (6433–6440). Only one ask is outstanding
//!   **for colliculus** per call; the runner may finish an abandoned ask later.
//!   A new ask refused busy after abandonment recovers as a gone fork: prepare
//!   another fork, use the next ask id and end the old fork best effort without
//!   waiting. An unexpected busy on a different id otherwise signals a client
//!   bug: fail that tool and log codes only. These methods make one attempt;
//!   the runtime owns serialization, retries and the 45 s deadline.
//! * Repeated `fork_end` succeeds; unknown, foreign or revoked forks return
//!   `unknown_fork` (6433–6436). Lease removal revokes forks with `unknown_fork`
//!   (6522–6526), which is in the gone-fork set. On an ask sent without
//!   `allowed_tools`, a `tool_call_refused` finish already ended the fork
//!   (`fork_answer.no_tools`); do not send another end for it. An ask with a
//!   tool list keeps the fork open on a refused tool call.
//! * `fork_prepare` returns only `{fork_id}` (6385–6386).
//!   `fork_idle_s` comes from describe, where it is required exactly with
//!   `fork_answer` (235–243), and is validated by `check_describe`.
//!
//! Media 0.1.9 `CONTRACT.md:460–468` orders reader, reuse and member checks
//! before front availability and routing admission. Its 0.2.6 kit's
//! `checks/stream_realtime.rs:1277–1395` checks both fork refusal reasons before
//! routing; it does not pin their order against catalog, price or credentials.
//! Reasons are open, so `no_head` is preserved rather than invented as a code.
//!
//! All operations except `fork_ask` have the configured vendor timeout. Ask
//! attempts deliberately have no vendor timeout: their caller owns the longer
//! deadline. Dropping a request future does not cancel remote runner work.

use std::{fmt, sync::Arc, time::Duration};

use colliculus_core::context::HeadSession;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::check_describe,
    fork_answer::{
        ForkAskReply, ForkAskRequest, ForkEndReply, ForkEndRequest, ForkPrepareReply,
        ForkPrepareRequest,
    },
    ops,
    run::{RunStatus, RunStatusRequest},
    send::{SendReply, SendRequest},
    send_status::SendStatusRequest,
    wire::read_reply,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use subc_client_rs::consumer::{CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::{PeerError, PeerTransport, SubcPeerTransport};

/// Errors retain a refusal for contract decisions, but never print its body.
#[derive(Clone)]
pub enum RunnerError {
    Peer(PeerError),
    Timeout,
    Undeclared,
}

impl fmt::Debug for RunnerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Peer(PeerError::Refused(_)) => "RunnerError::Refused(<redacted>)",
            Self::Peer(PeerError::Unavailable) => "RunnerError::Unavailable",
            Self::Peer(PeerError::InvalidReply) => "RunnerError::InvalidReply",
            Self::Timeout => "RunnerError::Timeout",
            Self::Undeclared => "RunnerError::Undeclared",
        })
    }
}

impl RunnerError {
    /// The runner's own refusal code, if it answered with one.
    pub fn refusal_code(&self) -> Option<&str> {
        match self {
            Self::Peer(PeerError::Refused(value)) => value.get("code").and_then(Value::as_str),
            _ => None,
        }
    }

    /// A short name for logs: the refusal code, or how the request failed.
    pub fn kind(&self) -> &str {
        self.refusal_code().unwrap_or(match self {
            Self::Peer(PeerError::Unavailable) => "transport_unavailable",
            Self::Peer(PeerError::InvalidReply) => "invalid_reply",
            Self::Peer(PeerError::Refused(_)) => "runner_refused",
            Self::Timeout => "timeout",
            Self::Undeclared => "undeclared",
        })
    }
}

/// Retains all discovery groups, including unknown future ones.
#[derive(Clone, Debug)]
pub struct RunnerDescription {
    pub groups: Vec<String>,
    pub fork_idle_s: Option<u64>,
    pub delivery_order_modes: Vec<cortexkit_role_llm_runner::delivery_order::Mode>,
}

impl RunnerDescription {
    pub fn declares(&self, group: &str) -> bool {
        self.groups.iter().any(|value| value == group)
    }

    pub fn can_read_run_status(&self) -> bool {
        self.declares(capabilities::RUN_OPS) && self.declares(capabilities::RUN_STATUS)
    }
}

#[derive(Clone)]
pub struct RunnerClient {
    transport: Arc<dyn PeerTransport>,
    timeout: Duration,
}

impl fmt::Debug for RunnerClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunnerClient")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl RunnerClient {
    pub fn new(transport: Arc<dyn PeerTransport>, vendor_timeout: Duration) -> Self {
        Self {
            transport,
            timeout: vendor_timeout,
        }
    }

    /// Uses the located session as bind identity, never as a request selector.
    /// Pass `service::lifecycle::launch_call_options()` unchanged: it carries
    /// the daemon-issued module identity, not a caller-supplied agent scope.
    pub fn live(
        consumer: Arc<SubcConsumer>,
        head: &HeadSession,
        options: CallOptions,
        vendor_timeout: Duration,
    ) -> Self {
        let (target, identity, options) = route(head, options, vendor_timeout);
        Self::new(
            Arc::new(SubcPeerTransport::new(consumer, target, identity, options)),
            vendor_timeout,
        )
    }

    async fn request<T: Serialize + Sync, A: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
        bounded: bool,
    ) -> Result<A, RunnerError> {
        let params =
            serde_json::to_value(params).map_err(|_| RunnerError::Peer(PeerError::InvalidReply))?;
        let call = self.transport.call(method, params);
        let bytes = if bounded {
            tokio::time::timeout(self.timeout, call)
                .await
                .map_err(|_| RunnerError::Timeout)?
        } else {
            call.await
        }
        .map_err(RunnerError::Peer)?;
        read_reply(&bytes).map_err(|_| RunnerError::Peer(PeerError::InvalidReply))
    }

    pub async fn describe(&self) -> Result<RunnerDescription, RunnerError> {
        use cortexkit_role_llm_runner::delivery_order::Mode;
        let raw: Value = self.request(ops::ROLE_DESCRIBE, &json!({}), true).await?;
        let reply = check_describe(&raw).map_err(|_| RunnerError::Peer(PeerError::InvalidReply))?;
        let delivery_order_modes = [
            Mode::ToolResult,
            Mode::TurnSystem,
            Mode::TurnSystemCleared,
            Mode::Steer,
            Mode::IdleStart,
        ]
        .into_iter()
        .filter(|mode| mode.is_declared_by(&reply))
        .collect();
        Ok(RunnerDescription {
            groups: reply.capabilities,
            fork_idle_s: reply.fork_idle_s,
            delivery_order_modes,
        })
    }

    pub async fn fork_prepare(&self) -> Result<ForkPrepareReply, RunnerError> {
        self.request(ops::SESSION_FORK_PREPARE, &ForkPrepareRequest::new(), true)
            .await
    }

    pub async fn fork_ask(&self, request: ForkAskRequest) -> Result<ForkAskReply, RunnerError> {
        self.request(ops::SESSION_FORK_ASK, &request, false).await
    }

    pub async fn fork_end(&self, fork_id: &str) -> Result<ForkEndReply, RunnerError> {
        self.request(ops::SESSION_FORK_END, &ForkEndRequest::new(fork_id), true)
            .await
    }

    pub async fn send(&self, request: SendRequest) -> Result<SendReply, RunnerError> {
        self.request(ops::SESSION_SEND, &request, true).await
    }

    pub async fn send_status(&self, send_id: &str) -> Result<SendReply, RunnerError> {
        self.request(
            ops::SESSION_SEND_STATUS,
            &SendStatusRequest::new(send_id),
            true,
        )
        .await
    }

    pub async fn run_status(
        &self,
        description: &RunnerDescription,
        run_id: &str,
    ) -> Result<RunStatus, RunnerError> {
        if !description.can_read_run_status() {
            return Err(RunnerError::Undeclared);
        }
        self.request(
            ops::RUN_STATUS,
            &RunStatusRequest::new().with_run_id(run_id),
            true,
        )
        .await
    }
}

fn route(
    head: &HeadSession,
    mut options: CallOptions,
    vendor_timeout: Duration,
) -> (RouteTarget, BindIdentity, CallOptions) {
    // The caller bounds ordinary calls; the transport must not cut a long ask
    // off at the shorter vendor timeout before the runtime's deadline.
    options.timeout = vendor_timeout.max(Duration::from_secs(45));
    options
        .role_versions
        .get_or_insert_with(Default::default)
        .insert("llm-runner".into(), "v1".into());
    (
        RouteTarget::ManagementSurface {
            module_id: head.runner_module.clone(),
        },
        BindIdentity::new(&head.harness, &head.session),
        options,
    )
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;
