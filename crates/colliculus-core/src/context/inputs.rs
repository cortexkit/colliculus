use super::{Board, RecentLines};
use async_trait::async_trait;
use cortexkit_role_media::errors::Refusal;

/// Registered display names, normalized from the identity and verified catalog replies.
#[derive(Debug, Clone, Default)]
pub struct RegisteredNames {
    pub agents: Vec<RegisteredAgent>,
    pub projects: Vec<RegisteredProject>,
    /// Only nonce-verified catalog entries belong here.
    pub module_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct RegisteredAgent {
    pub agent_id: String,
    pub display_name: String,
    pub workspace_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RegisteredProject {
    pub name: String,
    pub workspace_id: Option<String>,
    /// Include only owned remotes from project checkout roots whose remote
    /// discovery succeeded (the identity reply has no `remotesError` for that root).
    pub owned_repositories: Vec<OwnedRepository>,
}

#[derive(Debug, Clone)]
pub struct OwnedRepository {
    pub owner: String,
    pub repo: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeadSession {
    pub runner_module: String,
    pub harness: String,
    pub session: String,
    pub residence_epoch: u64,
}

#[derive(Debug, Clone, Default)]
pub struct Summary {
    pub title: String,
    pub text: String,
}

/// Answer order is significant: summaries are newest first, with title before text.
#[derive(Debug, Clone, Default)]
pub struct MagicContext {
    pub summaries: Vec<Summary>,
    pub memories: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextInputError {
    Unavailable,
    UnknownSession,
    ProjectPending,
    /// The peer is still preparing what was asked for, such as Magic Context
    /// reading a session's transcript; asking again after the wait may succeed.
    Transient {
        retry_after_ms: Option<u64>,
    },
}

impl ContextInputError {
    /// A content-free name for logs.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::UnknownSession => "unknown_session",
            Self::ProjectPending => "project_pending",
            Self::Transient { .. } => "transient",
        }
    }
}

/// Peer acquisition stays outside the pure pack builder. Implementations may cache
/// registered directories, but must locate the head anew for every build and must
/// not reuse summaries or memories after a failed location or read.
#[async_trait]
pub trait ContextInputs: Send + Sync {
    async fn registered_names(&self) -> Result<RegisteredNames, ContextInputError>;
    /// A refused location is None, not a previously located session.
    async fn locate_head(&self, agent_id: &str) -> Result<Option<HeadSession>, ContextInputError>;
    /// Without `newest`, the summaries come folded as the session's history
    /// head folds them; with it, they are the newest that many at full text.
    /// Either way they come newest first.
    async fn summaries(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
        newest: Option<u32>,
    ) -> Result<Vec<Summary>, ContextInputError>;
    /// The session's newest messages as Magic Context's chunk lines.
    async fn recent(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
    ) -> Result<RecentLines, ContextInputError>;
    /// The agent's open board. Prefrontal admits the read only while the named
    /// voice call holds the agent's head-reader lease.
    async fn board(&self, agent_id: &str, call_id: &str) -> Result<Board, ContextInputError>;
    async fn memories(
        &self,
        session: &HeadSession,
        purpose: &str,
        budget_tokens: u64,
    ) -> Result<Vec<String>, ContextInputError>;
    /// Abort and join tasks owned by the input client, if it has any.
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
