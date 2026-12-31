use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64},
        Arc, Mutex, OnceLock, RwLock,
    },
    time::Duration,
};

use colliculus_core::{
    budget::Budget, clock::Clock, context::ContextService, jobs::EngineBinding, store::Store,
};
use cortexkit_role_agent_orchestrator::{
    ops::{AWAITED_WORK_OPEN, AWAITED_WORK_PROGRESS},
    params::{OpenParams, ProgressParams},
    replies::{ItemReply, ItemState},
    AWAITED_WORK, AWAITED_WORK_CARD,
};
use cortexkit_role_budget::{MediaSpend, MediaUse, OutputFacts, VerdictRequest};
use cortexkit_role_media::{bias::MediaPrivacy, describe::Engine, jobs::JobInput};
use cortexkit_role_routing::{
    capabilities::MEDIA_CHOICES,
    describe::RoleDescribe,
    media_choices::{
        check_media_choices, MediaChoicesAnswer, MediaChoicesRequest, MediaEngineChoice,
    },
    ops::{ROLE_DESCRIBE, ROUTE_MEDIA_CHOICES},
    wire::read_reply,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_protocol::{
    scope::{ScopeKind, ScopeSelector, ScopeStamp, ScopeStatus, SCOPE_ON_BEHALF_OF_CAPABILITY},
    ErrorBody,
};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::{
    catalog::{CatalogEntry, CatalogError, CatalogService, CatalogValue, TrustCheck},
    config::Config,
    peers::{PeerError, PeerTransport},
    service::sets::{is_platform_account, preferred_account_provider, trust_reason},
    vault::{ProviderKeys, VaultInventory},
};

use super::{
    artifact_input,
    codes::Code,
    gates::TaskGates,
    inputs, models, pricing,
    restart::Look,
    runner::RunLane,
    scope::{peer_retry, ScopeError},
    start_image,
    store::{Input, Status, Task, Tasks},
    verdict::{self, Answer, Deferred},
    MediaKind, TRANSCRIPTION_ENABLED,
};
use crate::service::image_tool::{Cancel, DaemonPeers, Peers};

const PREFLIGHT: Duration = Duration::from_secs(10);
pub(super) const PEER_BOUND: Duration = Duration::from_secs(5);
pub(super) const RETENTION_MS: u64 = 24 * 60 * 60 * 1000;
const CLEANUP_RETRY_MS: u64 = 30_000;
/// How long to wait before asking routing for its engines a second time, if it
/// refused for the moment without saying for how long. The agent's tool call is open
/// meanwhile, so this is short.
const CHOICES_RETRY_MS: u64 = 500;
const RECONCILE_MAX_MS: u64 = 30 * 60 * 1000;
const ARTIFACT_MAKER: &str = "artifact-module-maker/v1";

pub(super) fn instance() -> &'static str {
    static INSTANCE: OnceLock<String> = OnceLock::new();
    INSTANCE.get_or_init(|| uuid::Uuid::new_v4().to_string())
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::service) struct Subject {
    pub scope: ScopeSelector,
    pub agent: String,
    pub project: Option<String>,
    /// The call came from a code program, whose scope names no project. The
    /// project is read from the chat's own scope before anything is spent.
    #[serde(skip)]
    pub from_program: bool,
}

impl Subject {
    pub fn admit(stamp: Option<&ScopeStamp>) -> Result<Self, Code> {
        let stamp = stamp.ok_or(Code::RouteUnavailable)?;
        let attributes = &stamp.attributes;
        if stamp.kind == ScopeKind::Worker || attributes.on_behalf_of_agent.is_some() {
            return Err(Code::WorkerUnsupported);
        }
        if attributes.flow_id.is_some() {
            return Err(Code::RouteUnavailable);
        }
        // A code program runs under a scope of its own that ends with the
        // program. A task outlives it, so the task belongs to the chat that ran
        // the program: the wake, the artifact and a later program's status call
        // all use the parent scope.
        let from_program = stamp.kind == ScopeKind::Ephemeral && attributes.run_id.is_some();
        let scope = if from_program {
            let parent = stamp
                .parent
                .as_ref()
                .filter(|parent| parent.owner == stamp.owner)
                .ok_or(Code::RouteUnavailable)?;
            ScopeSelector::new(
                parent.owner.clone(),
                &parent.scope_ref,
                Some(parent.scope_epoch),
            )
        } else if stamp.kind == ScopeKind::Head {
            ScopeSelector::new(
                stamp.owner.clone(),
                &stamp.scope_ref,
                Some(stamp.scope_epoch),
            )
        } else {
            return Err(Code::RouteUnavailable);
        };
        let agent = attributes
            .agent_id
            .clone()
            .filter(|id| !id.trim().is_empty())
            .ok_or(Code::RouteUnavailable)?;
        Ok(Self {
            scope,
            agent,
            project: stamp.project_id.clone(),
            from_program,
        })
    }

    fn owns(&self, task: &Task) -> bool {
        self.scope.owner == task.owner.scope.owner
            && self.scope.scope_ref == task.owner.scope.scope_ref
            && self.agent == task.owner.agent
    }
}

pub(in crate::service) struct MediaTools {
    pub(super) config: Config,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) tasks: Tasks,
    pub(super) budget: Budget,
    pub(super) bindings: Arc<RwLock<Vec<EngineBinding>>>,
    pub(super) sets: Option<Arc<crate::service::EngineSets>>,
    known_engines: Vec<Engine>,
    inventory: VaultInventory,
    pub(super) catalog: Arc<CatalogService>,
    pub(super) context: Arc<dyn ContextService>,
    pub(super) peers: Arc<dyn Peers>,
    pub(super) synced: tokio::sync::Mutex<bool>,
    pub(super) next_sync_at_ms: Mutex<Option<u64>>,
    pub(super) timer_driver: tokio::sync::Mutex<()>,
    pub(super) lane: Option<RunLane>,
    pub(super) gates: TaskGates,
    pub(super) step_retries: Mutex<HashMap<String, u64>>,
    pub(super) checking: Mutex<HashSet<String>>,
    pub(super) looks: Mutex<HashMap<String, Look>>,
    pub(super) restored_old_copy: AtomicBool,
    /// The start of this program, or the last time the model catalog couldn't be
    /// trusted. After either, the engines are declared again one by one, so for a
    /// while an engine that is missing says nothing about the ones to come.
    pub(super) engines_from_ms: AtomicU64,
}

/// A durable checking row belongs to its caller until the caller finishes or
/// leaves. After a restart there is no caller, so cleanup can take it over.
struct Checking<'a> {
    active: &'a Mutex<HashSet<String>>,
    id: String,
}

impl Drop for Checking<'_> {
    fn drop(&mut self) {
        self.active.lock().unwrap().remove(&self.id);
    }
}

pub(in crate::service) struct Inputs {
    pub config: Config,
    pub clock: Arc<dyn Clock>,
    pub store: Arc<Mutex<Store>>,
    pub budget: Budget,
    pub bindings: Arc<RwLock<Vec<EngineBinding>>>,
    pub known_engines: Vec<Engine>,
    pub inventory: VaultInventory,
    pub catalog: Arc<CatalogService>,
    pub context: Arc<dyn ContextService>,
}

enum Action {
    Models(MediaKind),
    Generate(MediaKind, Value),
    Task { id: String, cancel: bool },
}

impl Action {
    // Validate the action's shape before routing. Engine-specific rules are
    // checked later, once the model and its limits are known.
    fn parse(args: Value, transcription_enabled: bool) -> Result<Self, ErrorBody> {
        let Value::Object(mut args) = args else {
            return Err(Code::field("arguments"));
        };
        let action = args.remove("action");
        let action = action.as_ref().and_then(Value::as_str);
        match action {
            Some("models" | "generate") => {
                let kind = args.remove("kind").ok_or_else(|| Code::field("kind"))?;
                let kind = serde_json::from_value(kind).map_err(|_| Code::field("kind"))?;
                if kind == MediaKind::Transcription && !transcription_enabled {
                    return Err(Code::field("kind"));
                }
                if action == Some("models") {
                    reject_extra(&args, &[], &[])?;
                    return Ok(Self::Models(kind));
                }
                let (required, optional): (&[&str], &[&str]) = match kind {
                    MediaKind::Image => (
                        &["provider", "model", "prompt"],
                        &["size", "aspect_ratio", "resolution", "format", "count"],
                    ),
                    MediaKind::Video => (
                        &["provider", "model", "prompt", "duration_s"],
                        &["aspect_ratio", "start_image", "resolution", "audio"],
                    ),
                    MediaKind::Speech => (&["provider", "model", "text", "voice"], &["format"]),
                    MediaKind::Transcription => {
                        (&["provider", "model", "artifact_id"], &["language"])
                    }
                };
                reject_extra(&args, required, optional)?;
                let supplied = |field| args.get(field).is_some_and(|value| !value.is_null());
                for &field in required {
                    if !supplied(field) {
                        return Err(Code::field(field));
                    }
                }
                if kind == MediaKind::Image {
                    if supplied("size") == supplied("aspect_ratio") {
                        return Err(Code::field("size"));
                    }
                    if supplied("size") && supplied("resolution") {
                        return Err(Code::field("resolution"));
                    }
                }
                Ok(Self::Generate(kind, Value::Object(args)))
            }
            Some("status" | "cancel") => {
                let id = args.remove("task_id");
                reject_extra(&args, &[], &[])?;
                let id = match id {
                    Some(Value::String(id)) if !id.is_empty() => id,
                    _ => return Err(Code::field("task_id")),
                };
                Ok(Self::Task {
                    id,
                    cancel: action == Some("cancel"),
                })
            }
            _ => Err(Code::field("action")),
        }
    }
}

fn reject_extra(
    args: &Map<String, Value>,
    required: &[&str],
    optional: &[&str],
) -> Result<(), ErrorBody> {
    for field in args.keys().map(String::as_str) {
        if !required.contains(&field) && !optional.contains(&field) {
            return Err(Code::field(field));
        }
    }
    Ok(())
}

impl MediaTools {
    pub(in crate::service) fn daemon(
        inputs: Inputs,
        consumer: Arc<subc_client_rs::SubcConsumer>,
        handle: subc_client_rs::ModuleHandle,
        lane: RunLane,
    ) -> Result<Self, cortexkit_role_media::errors::Refusal> {
        let mut tools = Self::new(inputs, Arc::new(DaemonPeers(consumer, handle)))
            .map_err(Code::startup_refusal)?;
        tools.lane = Some(lane);
        Ok(tools)
    }

    pub(in crate::service) fn new(inputs: Inputs, peers: Arc<dyn Peers>) -> Result<Self, Code> {
        Ok(Self {
            engines_from_ms: AtomicU64::new(inputs.clock.now_ms()),
            restored_old_copy: AtomicBool::new(false),
            config: inputs.config,
            clock: inputs.clock,
            tasks: Tasks::new(inputs.store)?,
            budget: inputs.budget,
            bindings: inputs.bindings,
            sets: None,
            known_engines: inputs.known_engines,
            inventory: inputs.inventory,
            catalog: inputs.catalog,
            context: inputs.context,
            peers,
            synced: Default::default(),
            next_sync_at_ms: Default::default(),
            timer_driver: Default::default(),
            lane: None,
            gates: Default::default(),
            step_retries: Default::default(),
            checking: Default::default(),
            looks: Default::default(),
        })
    }

    pub(in crate::service) fn with_engine_sets(
        mut self,
        sets: Arc<crate::service::EngineSets>,
    ) -> Self {
        self.sets = Some(sets);
        self
    }

    /// How many orders of Fonsos are open. This never waits for the store.
    pub(in crate::service) fn open_orders(&self) -> usize {
        self.tasks.open_count()
    }

    pub(in crate::service) fn orders_waiting_for_tracker(&self) -> usize {
        self.tasks.waiting_for_tracker_count()
    }

    pub(in crate::service) async fn invoke(
        &self,
        subject: Subject,
        args: Value,
        cancelled: &Cancel,
    ) -> Result<Value, ErrorBody> {
        let action = Action::parse(args, TRANSCRIPTION_ENABLED)?;
        self.act(subject, action, cancelled)
            .await
            .map_err(|error| self.explain(error))
    }

    /// A withdrawn or unchecked model catalog empties the list of cloud engines
    /// and makes routing refuse, so a request fails in ways that hide the cause.
    fn explain(&self, error: ErrorBody) -> ErrorBody {
        if ![
            Code::RouteUnavailable,
            Code::EngineUnavailable,
            Code::PriceUnknown,
        ]
        .iter()
        .any(|code| error.code == code.as_str())
        {
            return error;
        }
        match self.catalog.trust() {
            trust if trust.is_withdrawn() => Code::CatalogWithdrawn.into(),
            TrustCheck::Unknown => Code::CatalogUnchecked.into(),
            _ => error,
        }
    }

    async fn act(
        &self,
        subject: Subject,
        action: Action,
        cancelled: &Cancel,
    ) -> Result<Value, ErrorBody> {
        let deadline = Instant::now() + PREFLIGHT;
        match action {
            Action::Models(kind) => {
                let (_, choices) = self
                    .choices(&subject, kind, deadline, cancelled, false)
                    .await?;
                let models = models::list(
                    &choices,
                    &kind.kind(),
                    self.privacy(kind),
                    |choice| self.runnable(kind, choice),
                    // Prices that may not be used are left out of the list.
                    |provider, model| entry(&self.catalog, provider, model).ok().flatten(),
                );
                let mut answer = json!({"kind":kind,"models":models});
                let inventory = self.inventory.snapshot();
                let unusable_keys: BTreeSet<_> = self
                    .cloud_providers(kind)
                    .into_iter()
                    .filter_map(|provider| {
                        let ProviderKeys::Unusable(accounts) = inventory.provider_keys(provider)
                        else {
                            return None;
                        };
                        preferred_account_provider(provider, accounts)
                    })
                    .collect();
                if !unusable_keys.is_empty() {
                    answer["unusable_keys"] = json!(unusable_keys);
                }
                Ok(answer)
            }
            Action::Task { id, cancel } => {
                let task = self.owned(&subject, &id)?;
                if !cancel || task.status.terminal() {
                    return Ok(task.reply());
                }
                self.cancel(&subject, task).await
            }
            Action::Generate(kind, args) => {
                self.generate(subject, kind, args, cancelled, deadline)
                    .await
            }
        }
    }

    pub(super) fn owned(&self, subject: &Subject, id: &str) -> Result<Task, Code> {
        self.tasks
            .get(id)?
            .filter(|task| {
                task.status.visible()
                    && subject.owns(task)
                    && task.settled_at_ms.is_none_or(|settled| {
                        self.clock.now_ms() < settled.saturating_add(RETENTION_MS)
                    })
            })
            .ok_or(Code::TaskNotFound)
    }

    pub(super) fn privacy(&self, kind: MediaKind) -> MediaPrivacy {
        colliculus_core::privacy::rule_for(&self.config.privacy, &kind.kind()).media
    }

    fn cloud_engines(&self, kind: MediaKind) -> impl Iterator<Item = &Engine> {
        let kind = kind.kind();
        self.known_engines
            .iter()
            .filter(move |engine| !engine.local && engine.kind == kind)
    }

    fn cloud_providers(&self, kind: MediaKind) -> BTreeSet<&str> {
        self.cloud_engines(kind)
            .map(|engine| engine.provider.as_str())
            .collect()
    }

    fn lacks_usable_key(&self, kind: MediaKind, account: &str, model: &str) -> bool {
        let inventory = self.inventory.snapshot();
        self.cloud_engines(kind)
            .filter(|engine| engine.model == model)
            .any(|engine| {
                let provider = engine.provider.as_str();
                let known_account = provider == account || is_platform_account(provider, account);
                match inventory.provider_keys(provider) {
                    ProviderKeys::None => known_account,
                    ProviderKeys::Unusable(accounts) => known_account || accounts.contains(account),
                    ProviderKeys::Unread | ProviderKeys::Usable => false,
                }
            })
    }

    /// The engine of this module that serves a choice routing listed.
    fn runnable(&self, kind: MediaKind, choice: &MediaEngineChoice) -> Option<Engine> {
        let engine = self
            .bindings
            .read()
            .ok()?
            .iter()
            .find(|binding| {
                binding.engine.kind == kind.kind()
                    && binding.engine.model == choice.model
                    && binding.account_provider == choice.provider
                    && binding.engine.local == choice.local
            })
            .map(|binding| binding.engine.clone())?;
        let off = self
            .tasks
            .switched_off(Some(&engine.provider), &engine.model);
        (!off.unwrap_or(false)).then_some(engine)
    }

    /// The provider that routing lists an engine under when a caller names it as the
    /// model catalog and the settings do: OpenAI's platform keys have a name of their own.
    fn account_provider(
        &self,
        kind: MediaKind,
        provider: &str,
        model: &str,
    ) -> Result<Option<String>, Code> {
        Ok(self
            .bindings
            .read()
            .map_err(|_| Code::TaskUnavailable)?
            .iter()
            .find(|binding| {
                binding.engine.kind == kind.kind()
                    && binding.engine.model == model
                    && binding.engine.provider == provider
            })
            .map(|binding| binding.account_provider.clone()))
    }

    /// Fill in the project of a call made from a code program. Spending rules
    /// can apply to a project, so a chat that can't be read stops the request
    /// instead of letting it pass without those rules.
    async fn resolve_program(&self, owner: &mut Subject, deadline: Instant) -> Result<(), Code> {
        if !owner.from_program {
            return Ok(());
        }
        let head = timeout_at(deadline, self.peers.describe(&owner.scope))
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|head| {
                head.status == ScopeStatus::Live && head.agent.as_ref() == Some(&owner.agent)
            })
            .ok_or(Code::RouteUnavailable)?;
        owner.project = head.project;
        Ok(())
    }

    async fn generate(
        &self,
        mut owner: Subject,
        kind: MediaKind,
        args: Value,
        cancelled: &Cancel,
        deadline: Instant,
    ) -> Result<Value, ErrorBody> {
        if kind == MediaKind::Video
            && args.get("aspect_ratio").is_none_or(Value::is_null)
            && args.get("start_image").is_none_or(Value::is_null)
        {
            // Neither video shape can start without its required field; do not ask
            // routing merely to discover an omitted argument.
            let (provider, model) = inputs::pin(&args)?;
            let bindings = self.bindings.read().map_err(|_| Code::TaskUnavailable)?;
            let engines = bindings
                .iter()
                .filter(|binding| binding.account_provider == provider)
                .map(|binding| &binding.engine)
                .chain(
                    self.known_engines
                        .iter()
                        .filter(|engine| engine.provider == provider),
                );
            let limits = engines
                .filter(|engine| engine.model == model && engine.kind == kind.kind())
                .find_map(|engine| start_image::Limits::for_engine(engine, &Map::new()));
            return Err(
                limits.map_or_else(|| Code::field("aspect_ratio"), |limits| limits.required())
            );
        }
        let privacy = self.privacy(kind);
        if privacy == MediaPrivacy::LocalOnly {
            let has_local = self
                .bindings
                .read()
                .map_err(|_| Code::TaskUnavailable)?
                .iter()
                .any(|binding| binding.engine.kind == kind.kind() && binding.engine.local);
            if kind == MediaKind::Image {
                self.config
                    .image_tool_privacy(has_local)
                    .map_err(|_| Code::PrivacyLocalOnly)?;
            } else if !has_local {
                return Err(Code::PrivacyLocalOnly.into());
            }
        }
        self.resolve_program(&mut owner, deadline).await?;
        let (card_capable, choices) = self
            .choices(&owner, kind, deadline, cancelled, true)
            .await?;
        let (named, model) = inputs::pin(&args)?;
        let account = self.account_provider(kind, named, model)?;
        let provider = account.as_deref().unwrap_or(named);
        let choice = choices
            .engines
            .iter()
            .find(|choice| choice.provider == provider && choice.model == model);
        if privacy == MediaPrivacy::LocalOnly && choice.is_some_and(|choice| !choice.local) {
            return Err(Code::PrivacyLocalOnly.into());
        }
        let runnable = choice.and_then(|choice| Some((choice, self.runnable(kind, choice)?)));
        let Some((choice, engine)) = runnable else {
            let code = if self.tasks.switched_off(None, model)? {
                Code::EngineSwitchedOff
            } else if privacy != MediaPrivacy::LocalOnly
                && self.lacks_usable_key(kind, provider, model)
                && trust_reason(&self.catalog.trust()).is_none()
            {
                Code::KeyRefused
            } else {
                Code::EngineUnavailable
            };
            return Err(code.into());
        };
        let provider = provider.to_owned();
        let model = model.to_owned();
        let (input, count, output, output_facts) = if kind == MediaKind::Transcription {
            let input = self
                .normalize_transcription(&owner, args, &engine, &choice.facts, deadline, cancelled)
                .await?;
            let (output, output_facts) = transcript_of(input.duration_ms());
            (Input::Transcription(input), 1, output, output_facts)
        } else {
            let input = inputs::normalize(kind, args, &engine, &choice.facts)?;
            let job_input = match (input.input, input.start_image) {
                (JobInput::Video(video), Some((id, limits))) => Input::VideoFromImage(
                    self.normalize_start_image(&owner, &id, &limits, video, deadline, cancelled)
                        .await?,
                ),
                (input, _) => Input::Job(input),
            };
            (job_input, input.count, input.output, input.output_facts)
        };
        if !engine.local && !self.budget.enabled() {
            return Err(Code::SpendCheckUnavailable.into());
        }
        let entry = if engine.local {
            None
        } else {
            entry(&self.catalog, &engine.provider, &model)?
        };
        let quote = pricing::quote_task(entry.as_ref(), &engine, &input, count)
            .map_err(|_| Code::PriceUnknown)?;
        let id = super::store::mint_task_id();
        let verdict_request = quote.map(|quote| {
            let mut request = VerdictRequest::new(
                &id,
                cortexkit_role_budget::Kind::Media,
                quote.est_cost_nanos,
            )
            .with_max_cost_nanos(quote.max_cost_nanos)
            .with_agent_id(&owner.agent)
            .with_media(MediaSpend::new(
                kind.budget_kind(),
                MediaUse::Alfonso,
                &provider,
                &model,
                output,
            ));
            request.project_id.clone_from(&owner.project);
            request.credential_id = self.budget.only_key(&engine.provider, &provider);
            request
        });
        let priced = verdict_request.is_some();
        let mut task = Task {
            id,
            revision: 0,
            owner,
            kind,
            provider,
            model,
            input: Some(input),
            count,
            priced,
            verdict_request,
            output_facts: priced.then_some(output_facts),
            status: Status::Checking,
            card_id: None,
            approval_owner: None,
            tracker_wait: None,
            hold_id: None,
            release_sent: false,
            open_attempted: false,
            visible_at_ms: None,
            next_reask_at_ms: None,
            terminal_at_ms: None,
            effect_acknowledged: false,
            settled_at_ms: None,
            code: None,
            run: super::store::Run {
                catalog_provider: Some(engine.provider),
                ..Default::default()
            },
        };
        // Keep cleanup from racing admission between the durable Checking row
        // and the decision about whether the task can become visible.
        let action = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::TaskUnavailable.into()),
            action = timeout_at(deadline, self.gates.lock(&task.id)) => action.map_err(|_| Code::TaskUnavailable)?,
        };
        let now = self.clock.now_ms();
        task.run.next_cleanup_at_ms = Some(now.saturating_add(CLEANUP_RETRY_MS));
        task.run.reconcile_until_ms = task.priced.then(|| now.saturating_add(RECONCILE_MAX_MS));
        self.checking.lock().unwrap().insert(task.id.clone());
        let _checking = Checking {
            active: &self.checking,
            id: task.id.clone(),
        };
        self.tasks.insert(&task)?;
        drop(action);
        let answer = match task.verdict_question() {
            Some(request) => {
                tokio::select! {
                    biased;
                    _ = cancelled.wait() => Answer::Deferred(Deferred::Silent),
                    answer = self.budget.media_verdict(request) => Answer::from(answer),
                }
            }
            None => Answer::Allow(None, None),
        };
        let _action = self.gates.lock(&task.id).await;
        // Opening the awaited-work item has its own short bound after a verdict,
        // rather than using up its time while Spending Tracker is away.
        let deadline = Instant::now() + PREFLIGHT;
        let visibility = match answer {
            Answer::Allow(hold, expires_at_ms) => {
                task.hold_id = hold;
                task.run.hold_expires_at_ms = expires_at_ms;
                Status::Accepted
            }
            Answer::Wait { card, owner } => {
                task.card_id = card;
                task.set_approval_owner(owner);
                Status::WaitingApproval
            }
            Answer::Fail(code) if code != Code::SpendingUnsettled => {
                self.tasks.delete(&task)?;
                return Err(code.into());
            }
            Answer::Deferred(_) | Answer::Fail(_) => {
                // A retry after `wait` could have placed a hold without its
                // answer reaching us, just like any other unanswered request.
                let code = match answer {
                    Answer::Fail(code) => code,
                    _ => Code::SpendCheckUnavailable,
                };
                let now = self.clock.now_ms();
                task.end(Status::Unresolved, None, now);
                task.run.next_cleanup_at_ms = Some(now.saturating_add(CLEANUP_RETRY_MS));
                // The original Checking row also carries the request and retry
                // deadline if the store cannot save this transition yet.
                if let Err(store_code) = self.save_task(&mut task) {
                    tracing::warn!(
                        task_id = task.id,
                        code = store_code.as_str(),
                        "media task reconciliation deferred"
                    );
                    if store_code == Code::DiskFull {
                        return Err(store_code.into());
                    }
                }
                return Err(code.into());
            }
        };
        task.run.reconcile_until_ms = None;
        match self.tasks.save(&mut task) {
            Ok(true) => {}
            failed => {
                self.abort(task).await;
                return Err(failed.err().unwrap_or(Code::TaskUnavailable).into());
            }
        }
        if let Err(code) = self
            .handoff(&mut task, visibility, card_capable, deadline, cancelled)
            .await
        {
            self.abort(task).await;
            return Err(if code == Code::DiskFull {
                code.into()
            } else {
                Code::TaskUnavailable.into()
            });
        }
        Ok(task.instant_reply())
    }
}

/// The priced entry, if any. Refused as an unavailable engine while the
/// catalog's trust doesn't allow its data to be used.
pub(super) fn entry(
    catalog: &CatalogService,
    provider: &str,
    model: &str,
) -> Result<Option<CatalogEntry>, Code> {
    match catalog.record(provider, model) {
        Ok(Some(record)) => Ok(match record.value {
            CatalogValue::Entry(entry) => Some(entry),
            CatalogValue::Tombstone => None,
        }),
        Ok(None) => Ok(None),
        // The price may be known. Only this look failed.
        Err(CatalogError::StoreUnavailable) => Err(Code::TaskUnavailable),
        Err(CatalogError::Withdrawn) => Err(Code::CatalogWithdrawn),
        Err(CatalogError::TrustUnknown) => Err(Code::CatalogUnchecked),
        Err(_) => Err(Code::EngineUnavailable),
    }
}

impl MediaTools {
    async fn choices(
        &self,
        owner: &Subject,
        kind: MediaKind,
        deadline: Instant,
        cancelled: &Cancel,
        handoff: bool,
    ) -> Result<(bool, MediaChoicesAnswer), ErrorBody> {
        let modules = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::RouteUnavailable.into()),
            modules = timeout_at(deadline, self.peers.catalog()) => modules.ok().and_then(Result::ok).ok_or(Code::RouteUnavailable)?,
        };
        let has = |module: &str, tag: &str| {
            modules.iter().any(|entry| {
                entry.module_id == module
                    && entry.is_running()
                    && entry.nonce_verified
                    && entry
                        .capabilities
                        .as_ref()
                        .is_some_and(|caps| caps.provides.iter().any(|cap| cap == tag))
            })
        };
        if handoff
            && (!has("prefrontal", ARTIFACT_MAKER)
                || (kind == MediaKind::Transcription
                    && !has("prefrontal", artifact_input::READ_CAPABILITY)))
        {
            return Err(Code::ArtifactUnavailable.into());
        }
        if !has("striatum", SCOPE_ON_BEHALF_OF_CAPABILITY) {
            return Err(Code::RouteUnavailable.into());
        }
        // Check that a finished task can wake its chat before anything is spent.
        let card_capable = handoff
            && tokio::select! {
                biased;
                _ = cancelled.wait() => return Err(Code::RouteUnavailable.into()),
                cards = self.wake_accepts_cards(&owner.scope, deadline) => cards?,
            };
        let request = MediaChoicesRequest::new(kind.consumer(), kind.choices_kind());
        let listed = async {
            let routing = self
                .open_peer("striatum", &owner.scope, deadline)
                .await
                .map_err(|error| ("route.open", error))?;
            // Routing names its optional operations in its own describe; the
            // daemon's catalog doesn't carry them.
            let described = routing_call(&*routing, ROLE_DESCRIBE, json!({}), deadline)
                .await
                .and_then(|describe: RoleDescribe| {
                    describe
                        .serves(MEDIA_CHOICES)
                        .then_some(())
                        .ok_or(PeerError::Unavailable)
                });
            described.map_err(|error| (ROLE_DESCRIBE, error))?;
            let ask = || routing_call(&*routing, ROUTE_MEDIA_CHOICES, request.clone(), deadline);
            let mut asked: Result<MediaChoicesAnswer, _> = ask().await;
            let wait = asked
                .as_ref()
                .err()
                .and_then(|error| peer_retry(error, self.clock.now_ms(), CHOICES_RETRY_MS));
            // Only if another full try still fits into this call.
            if let Some(again) = wait
                .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)))
                .filter(|again| *again + PEER_BOUND <= deadline)
            {
                sleep_until(again).await;
                asked = ask().await;
            }
            let answer = asked.map_err(|error| (ROUTE_MEDIA_CHOICES, error))?;
            check_media_choices(&request, &answer)
                .map_err(|_| (ROUTE_MEDIA_CHOICES, PeerError::InvalidReply))?;
            Ok(answer)
        };
        let listing = async {
            listed.await.map_err(|(step, error): (&str, PeerError)| {
                let code = match &error {
                    PeerError::InvalidReply => "invalid_reply",
                    error => super::scope::refusal(error).unwrap_or("unavailable"),
                };
                tracing::warn!(step, code, "routing didn't list media engines");
                let passing = step == ROUTE_MEDIA_CHOICES
                    && peer_retry(&error, self.clock.now_ms(), 0).is_some();
                Code::RouteUnavailable.refusal(passing)
            })
        };
        let answer = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::RouteUnavailable.into()),
            answer = listing => answer?,
        };
        Ok((card_capable, answer))
    }

    /// Whether prefrontal, which wakes a chat when its task ends, also accepts
    /// the task's approval card. An error means it can't wake the chat at all.
    async fn wake_accepts_cards(
        &self,
        scope: &ScopeSelector,
        deadline: Instant,
    ) -> Result<bool, Code> {
        let described = async {
            let peer = self.open_peer("prefrontal", scope, deadline).await?;
            wake_capabilities(&*peer, deadline).await
        };
        described.await.map_err(|error| {
            let code = match &error {
                PeerError::InvalidReply => "invalid_reply",
                error => super::scope::refusal(error).unwrap_or("unavailable"),
            };
            tracing::warn!(code, "the chat can't be woken when a media task ends");
            Code::RouteUnavailable
        })
    }

    pub(super) async fn open_peer(
        &self,
        module: &str,
        scope: &ScopeSelector,
        deadline: Instant,
    ) -> Result<Arc<dyn PeerTransport>, PeerError> {
        let deadline = deadline.min(Instant::now() + PEER_BOUND);
        let bound = deadline.saturating_duration_since(Instant::now());
        timeout_at(deadline, self.peers.open(module, scope.clone(), bound))
            .await
            .map_err(|_| PeerError::Unavailable)?
    }

    async fn handoff(
        &self,
        task: &mut Task,
        visibility: Status,
        card_capable: bool,
        deadline: Instant,
        cancelled: &Cancel,
    ) -> Result<(), Code> {
        task.open_attempted = true;
        if !self.tasks.save(task)? {
            return Err(Code::TaskUnavailable);
        }
        let open = async {
            let peer = self.open_peer("prefrontal", task.scope(), deadline).await?;
            self.sync(&*peer, deadline).await?;
            let mut params = OpenParams::new(instance(), &task.id, task.kind.label());
            if card_capable {
                params.card_id.clone_from(&task.card_id);
            }
            params.validate().map_err(|_| PeerError::InvalidReply)?;
            let reply: ItemReply = peer_call(&*peer, AWAITED_WORK_OPEN, params, deadline).await?;
            if reply.item.key != task.id || reply.item.state != ItemState::Open {
                return Err(PeerError::InvalidReply);
            }
            Ok(())
        };
        tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::TaskUnavailable),
            result = open => result.map_err(|_| Code::TaskUnavailable)?,
        }
        let now = self.clock.now_ms();
        task.status = visibility;
        task.visible_at_ms = Some(now);
        task.next_reask_at_ms =
            (visibility == Status::WaitingApproval).then(|| verdict::first_reask(now));
        if !self.tasks.save(task)? {
            return Err(Code::TaskUnavailable);
        }
        Ok(())
    }

    async fn abort(&self, mut task: Task) {
        task.end(Status::Aborted, None, self.clock.now_ms());
        task.visible_at_ms = None;
        task.run.next_cleanup_at_ms = None;
        let result = match self.save_task(&mut task) {
            Ok(()) => self.clean_internal(&mut task).await,
            Err(code) => Err(code),
        };
        if let Err(code) = result {
            tracing::warn!(
                task_id = task.id,
                code = code.as_str(),
                "media task cleanup deferred"
            );
        }
    }

    pub(super) async fn clean_internal(&self, task: &mut Task) -> Result<(), Code> {
        let now = self.clock.now_ms();
        task.run.next_cleanup_at_ms = Some(now.saturating_add(CLEANUP_RETRY_MS));
        if task.status == Status::Checking && task.run.reconcile_until_ms.is_none() {
            task.end(Status::Aborted, None, now);
        }
        self.save_task(task)?;
        if let Some(until) = task.run.reconcile_until_ms {
            if now < until {
                let request = task.verdict_question().ok_or(Code::InputUnavailable)?;
                match Answer::from(self.budget.poll_media_verdict(request, None).await) {
                    Answer::Deferred(_) => return Ok(()),
                    Answer::Allow(hold, _) => task.hold_id = hold,
                    // The caller was already told that the request failed.
                    Answer::Wait { owner, .. } => {
                        task.set_approval_owner(owner);
                        task.run.withdraw_card = true;
                    }
                    Answer::Fail(_) => {}
                }
            }
            task.end(Status::Aborted, None, now);
            task.run.reconcile_until_ms = None;
            self.save_task(task)?;
        }
        if task.open_attempted && self.send_internal_cancel(task).await {
            task.open_attempted = false;
            self.save_task(task)?;
        }
        self.withdraw_card(task).await?;
        self.release_hold(task).await?;
        if !task.open_attempted
            && !task.run.withdraw_card
            && (task.hold_id.is_none() || task.release_sent)
        {
            self.tasks.delete(task)?;
        }
        Ok(())
    }

    pub(super) async fn reask(&self, task: &mut Task) -> Result<(), Code> {
        let now = self.clock.now_ms();
        if verdict::expired(task, now) {
            task.end(Status::Failed, Some(Code::ApprovalExpired), now);
            self.tasks.save(task)?;
            return Ok(());
        }
        // Persist the next deadline before sending, so restart cannot create a burst of asks.
        task.next_reask_at_ms = Some(verdict::next_reask(now));
        if !self.tasks.save(task)? {
            return Ok(());
        }
        if self.lane.is_some() {
            let _gate = self.gates.lock(&task.id).await;
            let Some(current) = self.tasks.get(&task.id)? else {
                return Ok(());
            };
            if current.status != Status::WaitingApproval {
                return Ok(());
            }
            *task = current;
            match self.reopen(task, "prefrontal").await {
                Err(ScopeError::Gone) => return self.mark_gone(task).await,
                Err(ScopeError::Store(code)) => return Err(code),
                // Work that starts now might end with nobody to hand it to. An approval
                // stays valid, so it is still there at the next question.
                Err(_) => return Ok(()),
                Ok(_) => {}
            }
        }
        let request = task.verdict_question().ok_or(Code::InputUnavailable)?;
        let answer = Answer::from(
            self.budget
                .poll_media_verdict(request, Some(task.approval_owner()))
                .await,
        );
        verdict::apply(self, task, answer).await
    }

    /// Sends progress on a waiting or just-approved task. The item's card follows the
    /// task: a running task has none, so its progress clears the card.
    pub(super) async fn progress(&self, task: &Task, text: &str) {
        let _gate = self.gates.lock(&task.id).await;
        let Ok(Some(mut task)) = self.tasks.get(&task.id) else {
            return;
        };
        if !matches!(task.status, Status::WaitingApproval | Status::Running) {
            return;
        }
        let send = async {
            let card_capable = self
                .scoped(&mut task, "prefrontal", |peer, deadline| async move {
                    wake_capabilities(&*peer, deadline).await
                })
                .await?;
            let mut params = ProgressParams::new(instance(), &task.id, text);
            if card_capable {
                params.card_id.clone_from(&task.card_id);
            }
            params.validate().map_err(|_| PeerError::InvalidReply)?;
            self.awaited_call::<ItemReply>(&mut task, AWAITED_WORK_PROGRESS, params)
                .await
        };
        if matches!(send.await, Err(ScopeError::Gone)) {
            let _ = self.mark_gone(&mut task).await;
        }
    }
}

/// Prefrontal names its wake operations in its own describe; the daemon's
/// catalog doesn't carry them. Returns whether it accepts approval cards.
async fn wake_capabilities(peer: &dyn PeerTransport, deadline: Instant) -> Result<bool, PeerError> {
    let describe: cortexkit_role_tool_provider::describe::RoleDescribe =
        peer_call(peer, ROLE_DESCRIBE, json!({}), deadline).await?;
    let serves = |tag: &str| describe.capabilities.iter().any(|listed| listed == tag);
    if !serves(AWAITED_WORK) {
        return Err(PeerError::Unavailable);
    }
    Ok(serves(AWAITED_WORK_CARD))
}

pub(super) async fn peer_call<T: DeserializeOwned>(
    peer: &dyn PeerTransport,
    method: &str,
    params: impl Serialize,
    deadline: Instant,
) -> Result<T, PeerError> {
    let bytes = peer_bytes(peer, method, params, deadline).await?;
    serde_json::from_slice(&bytes).map_err(|_| PeerError::InvalidReply)
}

/// Call routing, whose replies are wrapped as `{"result": ...}`. Prefrontal's
/// awaited-work replies are not, so the two need their own readers.
async fn routing_call<T: DeserializeOwned>(
    peer: &dyn PeerTransport,
    method: &str,
    params: impl Serialize,
    deadline: Instant,
) -> Result<T, PeerError> {
    let bytes = peer_bytes(peer, method, params, deadline).await?;
    read_reply(&bytes).map_err(|_| PeerError::InvalidReply)
}

async fn peer_bytes(
    peer: &dyn PeerTransport,
    method: &str,
    params: impl Serialize,
    deadline: Instant,
) -> Result<Vec<u8>, PeerError> {
    let params = serde_json::to_value(params).map_err(|_| PeerError::InvalidReply)?;
    timeout_at(
        deadline.min(Instant::now() + PEER_BOUND),
        peer.call(method, params),
    )
    .await
    .map_err(|_| PeerError::Unavailable)?
}

/// What an approval card says about a transcript, in the units that a person uses.
fn transcript_of(duration_ms: u64) -> (String, OutputFacts) {
    let seconds = duration_ms.div_ceil(1_000);
    let length = match (seconds / 60, seconds % 60) {
        (0, seconds) => format!("{seconds} s"),
        (minutes, 0) => format!("{minutes} min"),
        (minutes, seconds) => format!("{minutes} min {seconds} s"),
    };
    let mut facts = OutputFacts::default();
    facts.duration_ms = Some(duration_ms);
    (format!("1 transcript, {length} of audio"), facts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_card_names_the_length_of_a_recording_in_minutes_and_seconds() {
        for (duration_ms, text) in [
            (900, "1 transcript, 1 s of audio"),
            (59_001, "1 transcript, 1 min of audio"),
            (125_000, "1 transcript, 2 min 5 s of audio"),
            (3_600_000, "1 transcript, 60 min of audio"),
        ] {
            let (output, facts) = transcript_of(duration_ms);
            assert_eq!(output, text);
            assert_eq!(
                serde_json::to_value(facts).unwrap(),
                json!({"duration_ms": duration_ms})
            );
        }
    }

    #[test]
    fn transcription_actions_refuse_the_kind_when_disabled() {
        let generate = json!({"action":"generate","kind":"transcription","provider":"fixture",
            "model":"fixture","artifact_id":"art_0000000000000030"});
        let models = json!({"action":"models","kind":"transcription"});
        for args in [generate, models] {
            assert!(Action::parse(args.clone(), true).is_ok());
            let refusal = Action::parse(args, false).err().unwrap();
            assert_eq!(refusal.code, "invalid_params");
            assert_eq!(
                refusal.detail,
                Some(json!({"field":"kind","retryable":false}))
            );
        }
    }
}
