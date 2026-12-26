use super::{
    builder::{pack_too_large, unknown_agent},
    ContextBuilder, ContextConfig, ContextInputError, ContextInputs, ContextService, FrontParts,
    MagicContext, RegisteredAgent, RegisteredNames, FRONT_RECENT_TOKENS, FRONT_SUMMARIES,
};
use crate::clock::Clock;
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::{
        check_pack, BiasPack, BiasTerm, ContextAnswer, ContextRequest, FrontPack, PackPurpose,
        UnchangedPack,
    },
    errors::{Refusal, RefusalClass, RefusalDetail},
};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::{RwLock, RwLockReadGuard},
    time::Instant,
};

/// A service owns no background work; its input client owns any polling tasks.
pub struct PackContextService {
    inputs: Arc<dyn ContextInputs>,
    clock: Arc<dyn Clock>,
    builder: ContextBuilder,
    fixtures: RwLock<Fixtures>,
    closed: RwLock<bool>,
}

#[derive(Default)]
struct Fixtures {
    owners: BTreeMap<String, String>,
    readers: BTreeMap<String, Vec<String>>,
    packs: BTreeMap<(String, String), ContextAnswer>,
}

/// The most summaries one request may ask for. Without a count, Magic Context
/// loads every summary of the chat before it applies the token budget, which
/// takes over a second in a long chat. Recent work ranks names best anyway.
const BIAS_SUMMARIES: u32 = 16;

/// A voice message recorded before an app has the list is transcribed without
/// it, so a build this slow is worth a log line that names the chat.
const SLOW_BIAS_INPUTS: Duration = Duration::from_secs(1);

async fn timed<T>(read: impl std::future::Future<Output = T>) -> (T, Duration) {
    let started = Instant::now();
    (read.await, started.elapsed())
}

impl PackContextService {
    pub fn new(
        inputs: Arc<dyn ContextInputs>,
        clock: Arc<dyn Clock>,
        config: ContextConfig,
    ) -> Self {
        Self {
            inputs,
            clock,
            builder: ContextBuilder::new(config),
            fixtures: RwLock::default(),
            closed: RwLock::new(false),
        }
    }

    async fn magic_context(&self, agent_id: &str) -> MagicContext {
        let started = Instant::now();
        let Ok(Some(session)) = self.inputs.locate_head(agent_id).await else {
            return MagicContext::default();
        };
        let located = started.elapsed();
        // Neither failed nor pending reads are cached here. In particular,
        // project_pending retries memories on the next build without delaying it.
        // Each read can take over a second and the caller waits for both, so
        // they run together.
        let ((summaries, summaries_took), (memories, memories_took)) = tokio::join!(
            timed(self.inputs.summaries(&session, 4096, Some(BIAS_SUMMARIES))),
            timed(self.inputs.memories(&session, "bias", 4096)),
        );
        let took = started.elapsed();
        if took >= SLOW_BIAS_INPUTS {
            tracing::info!(
                agent_id,
                harness = session.harness,
                session = session.session,
                took_ms = took.as_millis() as u64,
                locate_ms = located.as_millis() as u64,
                summaries_ms = summaries_took.as_millis() as u64,
                memories_ms = memories_took.as_millis() as u64,
                "name list inputs were slow"
            );
        }
        if matches!(summaries, Err(ContextInputError::UnknownSession))
            || matches!(memories, Err(ContextInputError::UnknownSession))
        {
            return MagicContext::default();
        }
        MagicContext {
            summaries: summaries.unwrap_or_default(),
            memories: memories.unwrap_or_default(),
        }
    }

    /// Read every part of the voice front's pack at once. A part whose read
    /// fails or is refused is left out and its reason logged: a call never
    /// fails because Magic Context or prefrontal is down.
    async fn front_parts(&self, agent_id: &str, call_id: Option<&str>) -> FrontParts {
        let omitted = |part: &str, reason: &str| {
            tracing::warn!(agent_id, part, reason, "voice front pack part omitted");
        };
        let board = async {
            match call_id {
                Some(call_id) => self
                    .inputs
                    .board(agent_id, call_id)
                    .await
                    .inspect_err(|error| omitted("board", error.reason()))
                    .ok(),
                None => None,
            }
        };
        let magic = async {
            let session = match self.inputs.locate_head(agent_id).await {
                Ok(Some(session)) => session,
                Ok(None) => {
                    omitted("summaries", "no_head");
                    omitted("recent", "no_head");
                    return (None, None);
                }
                Err(error) => {
                    omitted("summaries", error.reason());
                    omitted("recent", error.reason());
                    return (None, None);
                }
            };
            let (summaries, recent) = tokio::join!(
                self.inputs.summaries(
                    &session,
                    self.builder.config.front_summary_tokens,
                    Some(FRONT_SUMMARIES)
                ),
                self.inputs.recent(&session, FRONT_RECENT_TOKENS),
            );
            (
                summaries
                    .inspect_err(|error| omitted("summaries", error.reason()))
                    .ok(),
                recent
                    .inspect_err(|error| omitted("recent", error.reason()))
                    .ok(),
            )
        };
        let (board, (summaries, recent)) = tokio::join!(board, magic);
        FrontParts {
            summaries,
            recent,
            board,
        }
    }
}

#[async_trait]
impl ContextService for PackContextService {
    async fn configure_principals(
        &self,
        owners: BTreeMap<String, String>,
        readers: BTreeMap<String, Vec<String>>,
    ) -> Result<(), Refusal> {
        let mut fixtures = self.fixtures.write().await;
        fixtures.owners = owners;
        fixtures.readers = readers;
        Ok(())
    }

    async fn configure_pack(
        &self,
        agent_id: &str,
        purpose: &str,
        pack: Value,
    ) -> Result<(), Refusal> {
        // The conformance fixture is a complete pack, including its own version.
        // Preserve it verbatim rather than ranking or hashing test-supplied content.
        let answer = match purpose {
            "bias" => ContextAnswer::Bias(
                serde_json::from_value::<BiasPack>(pack).map_err(|_| invalid("pack"))?,
            ),
            "front" => ContextAnswer::Front(
                serde_json::from_value::<FrontPack>(pack).map_err(|_| invalid("pack"))?,
            ),
            _ => return Err(invalid("purpose")),
        };
        check_pack(&answer).map_err(|_| invalid("pack"))?;
        if !self.builder.fits(&answer)? {
            return Err(pack_too_large());
        }
        self.fixtures
            .write()
            .await
            .packs
            .insert((agent_id.into(), purpose.into()), answer);
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), Refusal> {
        // Wait for active builds before the input client releases its resources.
        let mut closed = self.closed.write().await;
        if !*closed {
            self.inputs.shutdown().await?;
            *closed = true;
        }
        Ok(())
    }

    async fn for_agent(
        &self,
        principal: &str,
        request: ContextRequest,
    ) -> Result<ContextAnswer, Refusal> {
        let _open = self.open().await?;
        let fixture = self
            .admit(principal, &request.agent_id, request.purpose)
            .await?;
        let names = self.names().await?;
        let agent = registered(&names, &request.agent_id)?;
        let answer = if let Some(pack) = fixture {
            pack
        } else if request.purpose == PackPurpose::Bias {
            self.bias(agent, &names).await?
        } else {
            self.front(agent, None).await?
        };
        let version = match &answer {
            ContextAnswer::Bias(pack) => &pack.version,
            ContextAnswer::Front(pack) => &pack.version,
            _ => return Err(invalid("pack")),
        };
        if request.if_version.as_ref() == Some(version) {
            let unchanged = ContextAnswer::Unchanged(UnchangedPack::new(true, version.clone()));
            if !self.builder.fits(&unchanged)? {
                return Err(pack_too_large());
            }
            Ok(unchanged)
        } else {
            Ok(answer)
        }
    }

    async fn spelling_hints(&self, agent_id: &str) -> Result<Vec<BiasTerm>, Refusal> {
        let _open = self.open().await?;
        let names = self.names().await?;
        match self.bias(registered(&names, agent_id)?, &names).await? {
            ContextAnswer::Bias(pack) => Ok(pack.terms),
            _ => Err(invalid("pack")),
        }
    }

    async fn front_for_call(
        &self,
        principal: &str,
        agent: &RegisteredAgent,
        call_id: &str,
    ) -> Result<ContextAnswer, Refusal> {
        let _open = self.open().await?;
        match self
            .admit(principal, &agent.agent_id, PackPurpose::Front)
            .await?
        {
            Some(pack) => Ok(pack),
            None => self.front(agent, Some(call_id)).await,
        }
    }
}

// Connected Devices asks for packs on behalf of paired devices.
const CONNECTED_DEVICES_READER: &str = "reserved:callosum";
// Alfonso desktop requests use the app identity, not the general local operator identity.
pub const DESKTOP_APP_READER: &str = "operator_app:alfonso-desktop";
pub const CONTEXT_READERS: [&str; 2] = [CONNECTED_DEVICES_READER, DESKTOP_APP_READER];

impl PackContextService {
    /// Keeps the service from shutting down while a pack is built.
    async fn open(&self) -> Result<RwLockReadGuard<'_, bool>, Refusal> {
        let closed = self.closed.read().await;
        if *closed {
            return Err(unavailable("context_unavailable"));
        }
        Ok(closed)
    }

    /// Admits a reader before anything is read about the agent, and gives the
    /// pack a test configured in place of a built one.
    async fn admit(
        &self,
        principal: &str,
        agent_id: &str,
        purpose: PackPurpose,
    ) -> Result<Option<ContextAnswer>, Refusal> {
        let fixtures = self.fixtures.read().await;
        let allowed = CONTEXT_READERS.contains(&principal)
            || fixtures
                .owners
                .get(agent_id)
                .is_some_and(|owner| owner == principal)
            || fixtures
                .readers
                .get(agent_id)
                .is_some_and(|readers| readers.iter().any(|reader| reader == principal));
        if !allowed {
            return Err(unknown_agent());
        }
        let purpose = match purpose {
            PackPurpose::Bias => "bias",
            PackPurpose::Front => "front",
            _ => return Err(invalid("purpose")),
        };
        let key = (agent_id.to_owned(), purpose.to_owned());
        Ok(fixtures.packs.get(&key).cloned())
    }

    async fn names(&self) -> Result<RegisteredNames, Refusal> {
        self.inputs
            .registered_names()
            .await
            .map_err(|_| unavailable("agent_directory_unavailable"))
    }

    async fn bias(
        &self,
        agent: &RegisteredAgent,
        names: &RegisteredNames,
    ) -> Result<ContextAnswer, Refusal> {
        let magic = self.magic_context(&agent.agent_id).await;
        self.builder
            .build_bias(&agent.agent_id, names, &magic, self.clock.now_ms())
    }

    async fn front(
        &self,
        agent: &RegisteredAgent,
        call_id: Option<&str>,
    ) -> Result<ContextAnswer, Refusal> {
        let parts = self.front_parts(&agent.agent_id, call_id).await;
        self.builder
            .build_front(&agent.display_name, &parts, self.clock.now_ms())
    }
}

fn registered<'a>(
    names: &'a RegisteredNames,
    agent_id: &str,
) -> Result<&'a RegisteredAgent, Refusal> {
    names
        .agents
        .iter()
        .find(|agent| agent.agent_id == agent_id)
        .ok_or_else(unknown_agent)
}

fn invalid(field: &str) -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "invalid context configuration".into(),
        RefusalDetail::new(RefusalClass::Permanent).with_members(BTreeMap::from([(
            "field".into(),
            Value::String(field.into()),
        )])),
    )
}

fn unavailable(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        "context input is unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}
