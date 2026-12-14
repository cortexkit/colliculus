use std::{
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};

use colliculus_core::{budget::Budget, clock::Clock, jobs::EngineBinding, store::Store};
use cortexkit_role_agent_orchestrator::{
    ops::{AWAITED_WORK_CANCEL, AWAITED_WORK_OPEN, AWAITED_WORK_PROGRESS, AWAITED_WORK_SYNC},
    params::{CancelParams, OpenParams, ProgressParams, SyncParams},
    replies::{ItemReply, ItemState, SyncReply},
    AWAITED_WORK, AWAITED_WORK_CARD,
};
use cortexkit_role_budget::{MediaSpend, MediaUse, VerdictRequest};
use cortexkit_role_media::bias::MediaPrivacy;
use cortexkit_role_routing::{
    capabilities::MEDIA_CHOICES,
    media_choices::{check_media_choices, MediaChoicesAnswer, MediaChoicesRequest},
    ops::ROUTE_MEDIA_CHOICES,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::{
    scope::{ScopeKind, ScopeSelector, ScopeStamp, SCOPE_ON_BEHALF_OF_CAPABILITY},
    ErrorBody,
};
use tokio::time::{timeout_at, Instant};

use crate::{
    catalog::{CatalogEntry, CatalogService, CatalogValue},
    config::Config,
    peers::{PeerError, PeerTransport},
};

use super::{
    codes::Code,
    inputs, models, pricing,
    store::{Status, Task, Tasks},
    verdict::{self, Answer},
    MediaKind, TRANSCRIPTION_ENABLED,
};
use crate::service::image_tool::{Cancel, DaemonPeers, Peers};

const PREFLIGHT: Duration = Duration::from_secs(10);
const PEER_BOUND: Duration = Duration::from_secs(5);
const RETENTION_MS: u64 = 24 * 60 * 60 * 1000;
const ARTIFACT_MAKER: &str = "artifact-module-maker/v1";

fn instance() -> &'static str {
    static INSTANCE: OnceLock<String> = OnceLock::new();
    INSTANCE.get_or_init(|| uuid::Uuid::new_v4().to_string())
}

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::service) struct Subject {
    pub scope: ScopeSelector,
    pub agent: String,
    pub project: Option<String>,
}

impl Subject {
    pub fn admit(stamp: Option<&ScopeStamp>) -> Result<Self, Code> {
        let stamp = stamp.ok_or(Code::RouteUnavailable)?;
        let attributes = &stamp.attributes;
        if stamp.kind == ScopeKind::Worker || attributes.on_behalf_of_agent.is_some() {
            return Err(Code::WorkerUnsupported);
        }
        if stamp.kind != ScopeKind::Head || attributes.flow_id.is_some() {
            return Err(Code::RouteUnavailable);
        }
        let agent = attributes
            .agent_id
            .clone()
            .filter(|id| !id.trim().is_empty())
            .ok_or(Code::RouteUnavailable)?;
        Ok(Self {
            scope: ScopeSelector::new(
                stamp.owner.clone(),
                &stamp.scope_ref,
                Some(stamp.scope_epoch),
            ),
            agent,
            project: stamp.project_id.clone(),
        })
    }

    fn owns(&self, task: &Task) -> bool {
        self.scope.owner == task.owner.scope.owner
            && self.scope.scope_ref == task.owner.scope.scope_ref
            && self.agent == task.owner.agent
    }
}

pub(in crate::service) struct MediaTools {
    config: Config,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) tasks: Tasks,
    pub(super) budget: Budget,
    bindings: Arc<RwLock<Vec<EngineBinding>>>,
    catalog: Arc<CatalogService>,
    peers: Arc<dyn Peers>,
    synced: tokio::sync::Mutex<bool>,
    reasks: tokio::sync::Mutex<()>,
}

pub(in crate::service) struct Inputs {
    pub config: Config,
    pub clock: Arc<dyn Clock>,
    pub store: Arc<Mutex<Store>>,
    pub budget: Budget,
    pub bindings: Arc<RwLock<Vec<EngineBinding>>>,
    pub catalog: Arc<CatalogService>,
}

impl MediaTools {
    pub(in crate::service) fn daemon(
        inputs: Inputs,
        consumer: Arc<subc_client_rs::SubcConsumer>,
    ) -> Result<Self, Code> {
        Self::new(inputs, Arc::new(DaemonPeers(consumer)))
    }

    pub(in crate::service) fn new(inputs: Inputs, peers: Arc<dyn Peers>) -> Result<Self, Code> {
        Ok(Self {
            config: inputs.config,
            clock: inputs.clock,
            tasks: Tasks::new(inputs.store)?,
            budget: inputs.budget,
            bindings: inputs.bindings,
            catalog: inputs.catalog,
            peers,
            synced: Default::default(),
            reasks: Default::default(),
        })
    }

    pub(in crate::service) async fn invoke(
        &self,
        subject: Subject,
        name: &str,
        args: Value,
        cancelled: &Cancel,
    ) -> Result<Value, ErrorBody> {
        let deadline = Instant::now() + PREFLIGHT;
        match name {
            "media_models" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Args {
                    kind: MediaKind,
                }
                let Args { kind } =
                    serde_json::from_value(args).map_err(|_| Code::field("kind"))?;
                let (_, choices) = self
                    .choices(&subject, kind, deadline, cancelled, false)
                    .await?;
                let models = models::list(
                    &choices,
                    &kind.kind(),
                    self.privacy(kind),
                    |provider, model| self.entry(provider, model),
                );
                Ok(json!({"kind":kind,"models":models}))
            }
            "media_task" | "media_cancel" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Args {
                    task_id: String,
                }
                let Args { task_id } =
                    serde_json::from_value(args).map_err(|_| Code::field("task_id"))?;
                let task = self.owned(&subject, &task_id)?;
                if name == "media_task" || task.status.terminal() {
                    return Ok(task.reply());
                }
                self.cancel(&subject, task).await
            }
            _ => {
                let kind = MediaKind::from_tool(name).ok_or(Code::RouteUnavailable)?;
                self.generate(subject, kind, args, cancelled, deadline)
                    .await
            }
        }
    }

    fn owned(&self, subject: &Subject, id: &str) -> Result<Task, Code> {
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

    fn privacy(&self, kind: MediaKind) -> MediaPrivacy {
        self.config
            .privacy
            .get(&kind.kind())
            .map_or(MediaPrivacy::RemoteAllowed, |rule| rule.media)
    }

    fn entry(&self, provider: &str, model: &str) -> Option<CatalogEntry> {
        match self.catalog.record(provider, model).ok()??.value {
            CatalogValue::Entry(entry) => Some(entry),
            CatalogValue::Tombstone => None,
        }
    }

    async fn generate(
        &self,
        owner: Subject,
        kind: MediaKind,
        args: Value,
        cancelled: &Cancel,
        deadline: Instant,
    ) -> Result<Value, ErrorBody> {
        if kind == MediaKind::Transcription && !TRANSCRIPTION_ENABLED {
            return Err(Code::RouteUnavailable.into());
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
        let (card_capable, choices) = self
            .choices(&owner, kind, deadline, cancelled, true)
            .await?;
        let (provider, model) = inputs::pin(&args)?;
        let choice = choices
            .engines
            .iter()
            .find(|choice| choice.provider == provider && choice.model == model)
            .ok_or(Code::EngineUnavailable)?;
        if privacy == MediaPrivacy::LocalOnly && !choice.local {
            return Err(Code::PrivacyLocalOnly.into());
        }
        let engine = self
            .bindings
            .read()
            .map_err(|_| Code::TaskUnavailable)?
            .iter()
            .find(|binding| {
                binding.engine.kind == kind.kind()
                    && binding.engine.model == model
                    && binding.account_provider == provider
                    && binding.engine.local == choice.local
            })
            .map(|binding| binding.engine.clone())
            .ok_or(Code::EngineUnavailable)?;
        let provider = provider.to_owned();
        let model = model.to_owned();
        let normalized = inputs::normalize(kind, args, &engine, &choice.facts)?;
        if !engine.local && !self.budget.enabled() {
            return Err(Code::SpendCheckUnavailable.into());
        }
        let quote = pricing::quote(
            (!engine.local)
                .then(|| self.entry(&engine.provider, &model))
                .flatten()
                .as_ref(),
            &engine,
            &normalized.input,
            None,
            normalized.count,
        )
        .map_err(|_| Code::PriceUnknown)?;
        let id = colliculus_core::budget::mint_request_id();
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
                normalized.output,
            ));
            request.project_id.clone_from(&owner.project);
            request
        });
        let mut task = Task {
            id,
            revision: 0,
            owner,
            kind,
            provider,
            model,
            input: Some(normalized.input),
            count: normalized.count,
            priced: verdict_request.is_some(),
            verdict_request,
            status: Status::Checking,
            card_id: None,
            hold_id: None,
            release_sent: false,
            open_attempted: false,
            visible_at_ms: None,
            next_reask_at_ms: None,
            terminal_at_ms: None,
            effect_acknowledged: false,
            settled_at_ms: None,
            code: None,
        };
        self.tasks.insert(&task)?;
        let answer = match task.verdict_request.clone() {
            Some(request) => Answer::from(self.budget.media_verdict(request).await),
            None => Answer::Allow(None),
        };
        let visibility = match answer {
            Answer::Allow(hold) => {
                task.hold_id = hold;
                Status::Accepted
            }
            Answer::Wait(card) => {
                task.card_id = Some(card);
                Status::WaitingApproval
            }
            Answer::Fail(code) => {
                self.tasks.delete(&task)?;
                return Err(code.into());
            }
            Answer::Unknown => {
                self.tasks.delete(&task)?;
                return Err(Code::SpendCheckUnavailable.into());
            }
        };
        match self.tasks.save(&mut task) {
            Ok(true) => {}
            _ => {
                self.budget.release(task.hold_id.take()).await;
                return Err(Code::TaskUnavailable.into());
            }
        }
        if self
            .handoff(&mut task, visibility, card_capable, deadline, cancelled)
            .await
            .is_err()
        {
            self.abort(task).await;
            return Err(Code::TaskUnavailable.into());
        }
        Ok(task.instant_reply())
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
    ) -> Result<(bool, MediaChoicesAnswer), Code> {
        let modules = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::RouteUnavailable),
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
        if handoff && !has("prefrontal", ARTIFACT_MAKER) {
            return Err(Code::ArtifactUnavailable);
        }
        if (handoff && !has("prefrontal", AWAITED_WORK))
            || !has("striatum", SCOPE_ON_BEHALF_OF_CAPABILITY)
            || !has("striatum", MEDIA_CHOICES)
        {
            return Err(Code::RouteUnavailable);
        }
        let request = MediaChoicesRequest::new(kind.consumer(), kind.kind().as_str());
        let answer = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::RouteUnavailable),
            answer = async {
                let routing = self.open_peer("striatum", &owner.scope, deadline).await?;
                peer_call(&*routing, ROUTE_MEDIA_CHOICES, request.clone(), deadline).await
            } => answer.map_err(|_| Code::RouteUnavailable)?,
        };
        check_media_choices(&request, &answer).map_err(|_| Code::RouteUnavailable)?;
        Ok((has("prefrontal", AWAITED_WORK_CARD), answer))
    }

    async fn open_peer(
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

    async fn sync(&self, peer: &dyn PeerTransport, deadline: Instant) -> Result<(), PeerError> {
        let mut synced = timeout_at(deadline, self.synced.lock())
            .await
            .map_err(|_| PeerError::Unavailable)?;
        if !*synced {
            // Internal rows never become visible, even if a lost reply left an item open.
            let open = self
                .tasks
                .all()
                .map_err(|_| PeerError::Unavailable)?
                .into_iter()
                .filter(|task| task.status.visible() && !task.effect_acknowledged)
                .map(|task| task.id)
                .collect();
            let params = SyncParams::new(instance(), open);
            params.validate().map_err(|_| PeerError::InvalidReply)?;
            let _: SyncReply = peer_call(peer, AWAITED_WORK_SYNC, params, deadline).await?;
            *synced = true;
        }
        Ok(())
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
            (visibility == Status::WaitingApproval).then(|| verdict::next_reask(now));
        if !self.tasks.save(task)? {
            return Err(Code::TaskUnavailable);
        }
        Ok(())
    }

    async fn abort(&self, mut task: Task) {
        task.end(Status::Aborted, None, self.clock.now_ms());
        task.visible_at_ms = None;
        if self.tasks.save(&mut task).unwrap_or(false) {
            self.clean_internal(task).await;
        }
    }

    async fn clean_internal(&self, mut task: Task) {
        let cancelled = !task.open_attempted || self.send_cancel(&task).await;
        if task.hold_id.is_some() && !task.release_sent {
            self.budget.release(task.hold_id.clone()).await;
            task.release_sent = true;
            if !self.tasks.save(&mut task).unwrap_or(false) {
                return;
            }
        }
        if cancelled {
            let _ = self.tasks.delete(&task);
        }
    }

    pub(in crate::service) async fn recover(&self) -> Result<(), Code> {
        for task in self
            .tasks
            .all()?
            .into_iter()
            .filter(|task| !task.status.visible())
        {
            self.clean_internal(task).await;
        }
        Ok(())
    }

    pub(in crate::service) fn next_timer(&self) -> Result<Option<u64>, Code> {
        Ok(self
            .tasks
            .all()?
            .into_iter()
            .filter_map(|task| {
                if task.status == Status::WaitingApproval {
                    Some(verdict::due(&task))
                } else {
                    task.settled_at_ms
                        .map(|settled| settled.saturating_add(RETENTION_MS))
                }
            })
            .min())
    }

    pub(in crate::service) async fn fire_timer(&self, now: u64) -> Result<(), Code> {
        let _gate = self.reasks.lock().await;
        for mut task in self.tasks.all()? {
            if task.status == Status::WaitingApproval && verdict::due(&task) <= now {
                self.reask(&mut task).await?;
            } else if task
                .settled_at_ms
                .is_some_and(|settled| settled.saturating_add(RETENTION_MS) <= now)
            {
                self.tasks.delete(&task)?;
            }
        }
        Ok(())
    }

    async fn reask(&self, task: &mut Task) -> Result<(), Code> {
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
        let request = task.verdict_request.clone().ok_or(Code::TaskUnavailable)?;
        let answer = Answer::from(self.budget.media_verdict(request).await);
        verdict::apply(self, task, answer).await
    }

    pub(super) async fn progress(&self, task: &Task, text: &str) {
        let deadline = Instant::now() + PEER_BOUND;
        let send = async {
            let modules = timeout_at(deadline, self.peers.catalog())
                .await
                .map_err(|_| PeerError::Unavailable)??;
            let card_capable = modules.iter().any(|entry| {
                entry.module_id == "prefrontal"
                    && entry.is_running()
                    && entry.nonce_verified
                    && entry.capabilities.as_ref().is_some_and(|caps| {
                        caps.provides.iter().any(|cap| cap == AWAITED_WORK_CARD)
                    })
            });
            let peer = self.open_peer("prefrontal", task.scope(), deadline).await?;
            self.sync(&*peer, deadline).await?;
            let mut params = ProgressParams::new(instance(), &task.id, text);
            if card_capable {
                params.card_id.clone_from(&task.card_id);
            }
            params.validate().map_err(|_| PeerError::InvalidReply)?;
            peer_call::<ItemReply>(&*peer, AWAITED_WORK_PROGRESS, params, deadline).await
        };
        let _ = send.await;
    }

    async fn cancel(&self, owner: &Subject, mut task: Task) -> Result<Value, ErrorBody> {
        loop {
            if task.status.terminal() || task.status == Status::Running {
                // Running work is owned by the job driver, not by the approval timer.
                return Ok(task.reply());
            }
            task.end(Status::Cancelled, None, self.clock.now_ms());
            if self.tasks.save(&mut task)? {
                if task.hold_id.is_some() && !task.release_sent {
                    self.budget.release(task.hold_id.clone()).await;
                    task.release_sent = true;
                    self.tasks.save(&mut task)?;
                }
                if self.send_cancel(&task).await {
                    task.effect_acknowledged = true;
                    task.settle(self.clock.now_ms());
                    self.tasks.save(&mut task)?;
                }
                return Ok(task.reply());
            }
            task = self.owned(owner, &task.id)?;
        }
    }

    async fn send_cancel(&self, task: &Task) -> bool {
        let deadline = Instant::now() + PEER_BOUND;
        let result = async {
            let peer = self.open_peer("prefrontal", task.scope(), deadline).await?;
            self.sync(&*peer, deadline).await?;
            peer_call::<ItemReply>(
                &*peer,
                AWAITED_WORK_CANCEL,
                CancelParams::new(instance(), &task.id),
                deadline,
            )
            .await
        }
        .await;
        match result {
            Ok(reply) => reply.item.key == task.id && reply.item.state.is_ended(),
            Err(PeerError::Refused(body)) => body["code"] == "unknown_key",
            Err(_) => false,
        }
    }
}

async fn peer_call<T: DeserializeOwned>(
    peer: &dyn PeerTransport,
    method: &str,
    params: impl Serialize,
    deadline: Instant,
) -> Result<T, PeerError> {
    let params = serde_json::to_value(params).map_err(|_| PeerError::InvalidReply)?;
    let bytes = timeout_at(
        deadline.min(Instant::now() + PEER_BOUND),
        peer.call(method, params),
    )
    .await
    .map_err(|_| PeerError::Unavailable)??;
    serde_json::from_slice(&bytes).map_err(|_| PeerError::InvalidReply)
}
