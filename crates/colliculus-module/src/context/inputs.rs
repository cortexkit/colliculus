use crate::peers::{ContextInputs as PeerInputs, PeerError};
use async_trait::async_trait;
use colliculus_core::context::{
    Board, ContextInputError, ContextInputs, HeadSession, OwnedRepository, RecentLines,
    RegisteredAgent, RegisteredNames, RegisteredProject, Summary,
};
use cortexkit_agent_identity::{AgentFleetIdentityReply, Presence};
use cortexkit_project_identity::{EnumerateReply, Outcome};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Default)]
struct DirectoryCache {
    fleet: Option<(String, Vec<RegisteredAgent>)>,
    projects: Option<(String, i64, Vec<RegisteredProject>)>,
}

/// Cache only registered directories, never a head session or Magic Context text.
/// Polling is serialized so a delayed older reply cannot overwrite a newer token.
pub struct DirectoryInputs {
    peers: Arc<dyn PeerInputs>,
    cache: Mutex<DirectoryCache>,
}

impl DirectoryInputs {
    pub fn new(peers: Arc<dyn PeerInputs>) -> Self {
        Self {
            peers,
            cache: Mutex::default(),
        }
    }

    async fn fleet(&self, cache: &mut DirectoryCache) -> Result<(), ContextInputError> {
        let params = match &cache.fleet {
            Some((token, _)) => json!({"token": token}),
            None => json!({}),
        };
        let reply = self
            .peers
            .fleet_identity(params)
            .await
            .and_then(decode::<AgentFleetIdentityReply>);
        match reply {
            Ok(reply) if !reply.unchanged => {
                let Presence::Present(agents) = reply.agents else {
                    return Err(ContextInputError::Unavailable);
                };
                cache.fleet = Some((
                    reply.token,
                    agents
                        .into_iter()
                        .map(|agent| RegisteredAgent {
                            agent_id: agent.agent_id,
                            display_name: agent.display_name,
                            workspace_id: match agent.workspace {
                                Presence::Present(workspace) => Some(workspace.id),
                                _ => None,
                            },
                        })
                        .collect(),
                ));
            }
            Ok(reply) => {
                if !cache
                    .fleet
                    .as_ref()
                    .is_some_and(|(token, _)| token == &reply.token)
                {
                    return Err(ContextInputError::Unavailable);
                }
            }
            Err(_) if cache.fleet.is_some() => {}
            Err(_) => return Err(ContextInputError::Unavailable),
        }
        Ok(())
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, PeerError> {
    match serde_json::from_value::<Outcome<T>>(value).map_err(|_| PeerError::InvalidReply)? {
        Outcome::Success(success) => Ok(success.result),
        Outcome::Refusal(refusal) => Err(PeerError::Refused(
            serde_json::to_value(refusal).map_err(|_| PeerError::InvalidReply)?,
        )),
        _ => Err(PeerError::InvalidReply),
    }
}

fn input_error(error: PeerError) -> ContextInputError {
    match error {
        PeerError::Refused(value) => match value.get("code").and_then(Value::as_str) {
            Some("unknown_session") => ContextInputError::UnknownSession,
            Some("project_pending") => ContextInputError::ProjectPending,
            Some("transient") => ContextInputError::Transient {
                retry_after_ms: value
                    .pointer("/detail/retry_after_ms")
                    .and_then(Value::as_u64),
            },
            _ => ContextInputError::Unavailable,
        },
        _ => ContextInputError::Unavailable,
    }
}

#[derive(Deserialize)]
struct LocatedHead {
    runner_module: String,
    harness: String,
    session: String,
    residence_epoch: u64,
}

#[derive(Deserialize)]
struct Summaries {
    summaries: Vec<SummaryText>,
}

#[derive(Deserialize)]
struct SummaryText {
    title: String,
    text: String,
}

#[derive(Deserialize)]
struct Memories {
    memories: Vec<MemoryText>,
}

#[derive(Deserialize)]
struct MemoryText {
    text: String,
}

#[derive(Deserialize)]
struct Catalog {
    modules: Vec<CatalogModule>,
}

#[derive(Deserialize)]
struct CatalogModule {
    module_id: String,
    nonce_verified: bool,
}

#[async_trait]
impl ContextInputs for DirectoryInputs {
    async fn registered_names(&self) -> Result<RegisteredNames, ContextInputError> {
        let mut cache = self.cache.lock().await;
        self.fleet(&mut cache).await?;
        if let Ok(reply) = self
            .peers
            .enumerate(json!({}))
            .await
            .and_then(decode::<EnumerateReply>)
        {
            let unchanged = cache
                .projects
                .as_ref()
                .is_some_and(|(incarnation, generation, _)| {
                    incarnation == &reply.incarnation && *generation == reply.generation
                });
            if !unchanged {
                let projects = reply
                    .projects
                    .into_iter()
                    .map(|project| RegisteredProject {
                        name: project.name,
                        workspace_id: project.workspace_id,
                        owned_repositories: project
                            .root_records
                            .unwrap_or_default()
                            .into_iter()
                            .filter(|root| root.remotes_error.is_none())
                            .flat_map(|root| root.remotes)
                            .filter(|remote| remote.owned)
                            .map(|remote| OwnedRepository {
                                owner: remote.owner,
                                repo: remote.repo,
                            })
                            .collect(),
                    })
                    .collect();
                cache.projects = Some((reply.incarnation, reply.generation, projects));
            }
        }
        let module_ids = self
            .peers
            .catalog_list()
            .await
            .and_then(|value| {
                serde_json::from_value::<Catalog>(value).map_err(|_| PeerError::InvalidReply)
            })
            .map(|catalog| {
                catalog
                    .modules
                    .into_iter()
                    .filter(|module| module.nonce_verified)
                    .map(|module| module.module_id)
                    .collect()
            })
            .unwrap_or_default();
        Ok(RegisteredNames {
            agents: cache
                .fleet
                .as_ref()
                .map(|(_, agents)| agents.clone())
                .unwrap_or_default(),
            projects: cache
                .projects
                .as_ref()
                .map(|(_, _, projects)| projects.clone())
                .unwrap_or_default(),
            module_ids,
        })
    }

    async fn locate_head(&self, agent_id: &str) -> Result<Option<HeadSession>, ContextInputError> {
        match self
            .peers
            .runner_head_locate(json!({"agent_id": agent_id}))
            .await
            .and_then(decode::<LocatedHead>)
        {
            Ok(head) => Ok(Some(HeadSession {
                runner_module: head.runner_module,
                harness: head.harness,
                session: head.session,
                residence_epoch: head.residence_epoch,
            })),
            // A refusal is deliberately not a cache lookup: moved and missing heads
            // must not retain rankings from their previous session.
            Err(PeerError::Refused(_)) => Ok(None),
            Err(error) => Err(input_error(error)),
        }
    }

    async fn summaries(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
        newest: Option<u32>,
    ) -> Result<Vec<Summary>, ContextInputError> {
        let mut params = json!({
            "session": {"harness": session.harness, "session": session.session},
            "budget_tokens": budget_tokens,
        });
        if let Some(newest) = newest {
            params["newest"] = newest.into();
        }
        self.peers
            .summaries(params)
            .await
            .and_then(decode::<Summaries>)
            .map(|reply| {
                reply
                    .summaries
                    .into_iter()
                    .map(|summary| Summary {
                        title: summary.title,
                        text: summary.text,
                    })
                    .collect()
            })
            .map_err(input_error)
    }

    async fn memories(
        &self,
        session: &HeadSession,
        purpose: &str,
        budget_tokens: u64,
    ) -> Result<Vec<String>, ContextInputError> {
        self.peers
            .memories(json!({
                "session": {"harness": session.harness, "session": session.session},
                "purpose": purpose,
                "budget_tokens": budget_tokens,
            }))
            .await
            .and_then(decode::<Memories>)
            .map(|reply| {
                reply
                    .memories
                    .into_iter()
                    .map(|memory| memory.text)
                    .collect()
            })
            .map_err(input_error)
    }

    async fn recent(
        &self,
        session: &HeadSession,
        budget_tokens: u64,
    ) -> Result<RecentLines, ContextInputError> {
        self.peers
            .recent(json!({
                "session": {"harness": session.harness, "session": session.session},
                "budget_tokens": budget_tokens,
            }))
            .await
            .and_then(decode::<RecentLines>)
            .map_err(input_error)
    }

    async fn board(&self, agent_id: &str, call_id: &str) -> Result<Board, ContextInputError> {
        self.peers
            .head_reader_board(json!({"agent_id": agent_id, "call_id": call_id}))
            .await
            .and_then(decode::<Board>)
            .map_err(input_error)
    }
}
