//! Live eligibility replaces declared facts only after the daemon accepts it.

use super::{
    engine_availability::{EngineAvailability, EngineAvailabilityRow, UnavailableReason},
    internal_error,
};
use crate::{
    catalog::{CatalogError, CatalogReadError, CatalogService, CatalogValue, TrustCheck},
    config::{LocalSpeechModel, OnlineVoiceModel, VoiceMessageModel, DEFAULT_CALL_MODEL},
    describe::EngineCatalog,
    peers::local_speech::{LocalSpeech, Offer, PROVIDER as LOCAL_PROVIDER},
    vault::{InventorySnapshot, ProviderKeys, VaultInventory, VaultService},
};
use async_trait::async_trait;
use colliculus_core::{jobs::EngineBinding, usage::trials::Trial};
use colliculus_engines::{
    engine::may_carry_key,
    rows::{request_url, EngineRow},
};
use cortexkit_role_media::{
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
};
use serde::Serialize;
use std::{
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};
use subc_client_rs::{CatalogUpdateError, ModuleHandle};

const UNREAD_RETRY: Duration = Duration::from_secs(30);
/// A bus wake announces a change of catalog trust at once. This look at the
/// trust file covers a wake that never arrives.
const TRUST_CHECK: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishResult {
    Accepted,
    NotSupported,
    Retry,
}

/// Publication must acknowledge the complete replacement before facts switch.
#[async_trait]
pub trait EngineSetPublisher: Send + Sync {
    async fn publish(
        &self,
        catalog: &EngineCatalog,
        voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult;
    fn set_handle(&self, _handle: ModuleHandle) {}
    /// Whether something beside the engines still has to be declared.
    fn unannounced(&self) -> bool {
        false
    }
}

#[derive(Default)]
pub struct LivePublisher {
    handle: OnceLock<ModuleHandle>,
    /// The chosen call model, if the settings name another one than the default.
    call_model: OnceLock<String>,
    /// Why no declaration with the chosen call model has been accepted yet.
    unannounced: Mutex<Option<&'static str>>,
}

const UPDATE_UNSUPPORTED: &str = "call_model_update_unsupported";
const UPDATE_UNCONFIRMED: &str = "call_model_update_unconfirmed";

/// The refusal of a call while routing would give it another model than the chosen
/// one. `reason` is what [`LivePublisher::unannounced_call_model`] says.
pub(super) fn call_model_refusal(reason: &'static str) -> Refusal {
    let (mut detail, message) = if reason == UPDATE_UNSUPPORTED {
        (
            RefusalDetail::new(RefusalClass::Permanent),
            "This version of CortexKit can't use the chosen call model. Update CortexKit, or choose the default call model.",
        )
    } else {
        (
            RefusalDetail::new(RefusalClass::Transient)
                .with_retry_after_ms(UNREAD_RETRY.as_millis() as u64),
            "The chosen call model isn't announced to AI Model Routing yet. Try again in a moment.",
        )
    };
    detail.members.insert("reason".into(), reason.into());
    Refusal::new("engine_unavailable".into(), message.into(), detail)
}

impl LivePublisher {
    pub(super) async fn withdraw_engines(&self) {
        let empty = EngineCatalog::from_engines(Vec::new());
        self.publish_catalog(&empty, None).await;
    }

    /// Managed settings arrive after HELLO, which declared the default call model.
    /// From here on every declaration names the chosen one. Until the daemon has
    /// accepted one of them, [`EngineSets::run`] goes on trying.
    pub(super) async fn activate_call_model(&self, call_model: &str, catalog: &EngineCatalog) {
        if call_model == DEFAULT_CALL_MODEL {
            return;
        }
        let _ = self.call_model.set(call_model.to_owned());
        *self.unannounced.lock().unwrap() = Some(UPDATE_UNCONFIRMED);
        self.publish_catalog(catalog, None).await;
        if let Some(code) = self.unannounced_call_model() {
            tracing::warn!(
                code,
                "chosen call model not announced yet; calls are refused"
            );
        }
    }

    pub(super) fn unannounced_call_model(&self) -> Option<&'static str> {
        *self.unannounced.lock().unwrap()
    }

    async fn publish_catalog(
        &self,
        catalog: &EngineCatalog,
        voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult {
        let call_model = self
            .call_model
            .get()
            .map_or(DEFAULT_CALL_MODEL, String::as_str);
        let result = self
            .publish_for(catalog, call_model, voice_message_model)
            .await;
        // The daemon keeps what it accepted, so a later failure changes nothing.
        let mut unannounced = self.unannounced.lock().unwrap();
        if unannounced.is_some() {
            *unannounced = match result {
                PublishResult::Accepted => None,
                PublishResult::NotSupported => Some(UPDATE_UNSUPPORTED),
                PublishResult::Retry => Some(UPDATE_UNCONFIRMED),
            };
        }
        result
    }

    async fn publish_for(
        &self,
        catalog: &EngineCatalog,
        call_model: &str,
        voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult {
        let Some(handle) = self.handle.get() else {
            return PublishResult::Retry;
        };
        let Ok(declarations) =
            super::manifest::role_declarations(catalog, call_model, voice_message_model)
        else {
            return PublishResult::Retry;
        };
        match handle.update_role_declarations(declarations).await {
            Ok(()) => PublishResult::Accepted,
            Err(CatalogUpdateError::NotSupported) => PublishResult::NotSupported,
            Err(_) => PublishResult::Retry,
        }
    }
}

#[async_trait]
impl EngineSetPublisher for LivePublisher {
    fn set_handle(&self, handle: ModuleHandle) {
        let _ = self.handle.set(handle);
    }

    fn unannounced(&self) -> bool {
        self.unannounced_call_model().is_some()
    }

    async fn publish(
        &self,
        catalog: &EngineCatalog,
        voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult {
        self.publish_catalog(catalog, voice_message_model).await
    }
}

pub struct UnsupportedPublisher;

#[async_trait]
impl EngineSetPublisher for UnsupportedPublisher {
    async fn publish(
        &self,
        _catalog: &EngineCatalog,
        _voice_message_model: Option<OnlineVoiceModel>,
    ) -> PublishResult {
        PublishResult::NotSupported
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct UnpricedEngine {
    pub provider: String,
    pub model: String,
    pub kind: Kind,
    pub billing_unit: String,
}

pub struct EngineSetSnapshot {
    pub runnable: Vec<EngineBinding>,
    /// The local models that a voice message should go to first, the best one first.
    pub preferred: Vec<String>,
    online_voice_model: Option<OnlineVoiceModel>,
    pub(super) voice_message_unavailable: Option<(String, &'static str)>,
    pub unpriced: Vec<UnpricedEngine>,
    /// Each compiled engine that is not runnable now, as `provider/model` with
    /// the first reason found, so an operator can tell from health alone why an
    /// engine is missing from the declaration.
    pub unavailable: Vec<(String, &'static str)>,
    pub(super) engine_switched_off: bool,
    availability: EngineAvailability,
    /// Explicit switches are still relevant to health if an earlier check
    /// already explains why the engine is unavailable.
    pub(super) switched_off: std::collections::BTreeSet<(String, String)>,
    /// The runnable engines that were never used on this computer.
    pub untried: Vec<String>,
}

#[derive(Default)]
struct VoiceMessageDeclaration {
    preferred: Vec<String>,
    online_model: Option<OnlineVoiceModel>,
}

/// Shared live inputs also remain available to checks on recovered jobs.
pub struct EngineSets {
    pub inventory: VaultInventory,
    pub catalog: Arc<CatalogService>,
    rows: Vec<EngineRow>,
    vault: Arc<dyn VaultService>,
    publisher: Arc<dyn EngineSetPublisher>,
    declared: Arc<RwLock<Vec<EngineBinding>>>,
    /// What was declared about voice routing together with `declared`. Read and
    /// written only while `declared` is locked so both reflect the same update.
    voice_message: RwLock<VoiceMessageDeclaration>,
    /// Settings reads need the last completed look, even if publishing the new
    /// routing declaration is still waiting for the daemon.
    availability: RwLock<Option<EngineAvailability>>,
    local_speech: Option<Arc<LocalSpeech>>,
    unsupported: tokio::sync::Mutex<bool>,
    /// The verified trust id the rows were last read for.
    read_for: Mutex<Option<String>>,
}

impl EngineSets {
    pub fn new(
        rows: Vec<EngineRow>,
        vault: Arc<dyn VaultService>,
        catalog: Arc<CatalogService>,
        publisher: Arc<dyn EngineSetPublisher>,
    ) -> Self {
        Self {
            rows,
            vault,
            catalog,
            publisher,
            inventory: VaultInventory::default(),
            declared: Arc::default(),
            voice_message: RwLock::default(),
            availability: RwLock::default(),
            local_speech: None,
            unsupported: tokio::sync::Mutex::new(false),
            read_for: Mutex::default(),
        }
    }

    /// Declares the speech models of this computer beside the compiled engines.
    pub fn with_local_speech(mut self, local_speech: Arc<LocalSpeech>) -> Self {
        self.local_speech = Some(local_speech);
        self
    }

    pub(super) fn look_at_local_models(&self) {
        if let Some(local_speech) = &self.local_speech {
            local_speech.look_again();
        }
    }

    /// Source failures leave unknown inventory or the last durable catalog record.
    pub async fn initialize(&self) -> Result<EngineCatalog, Refusal> {
        self.inventory.refresh(self.vault.as_ref()).await;
        let inventory = self.inventory.snapshot();
        let readable: Vec<_> = self
            .rows
            .iter()
            .filter(|row| inventory.has_usable_key(&row.engine.provider))
            .collect();
        // Without a usable key there is nothing to read, so startup does not
        // wait for an answer about trust either.
        let trust = if readable.is_empty() {
            self.catalog.trust()
        } else {
            self.catalog.refresh_trust().await
        };
        *self.read_for.lock().expect("catalog trust id poisoned") =
            trust.verified_id().map(str::to_owned);
        let reads = readable
            .into_iter()
            .map(|row| self.catalog.trigger(row).wait());
        futures_util::future::join_all(reads).await;
        let snapshot = self.snapshot()?;
        self.remember_availability(&snapshot)?;
        self.accept(&snapshot)?;
        self.declared_catalog()
    }

    fn accept(&self, snapshot: &EngineSetSnapshot) -> Result<(), Refusal> {
        let unavailable = || internal_error("declared facts unavailable");
        let mut declared = self.declared.write().map_err(|_| unavailable())?;
        let mut voice_message = self.voice_message.write().map_err(|_| unavailable())?;
        declared.clone_from(&snapshot.runnable);
        voice_message.preferred.clone_from(&snapshot.preferred);
        voice_message.online_model = snapshot.online_voice_model;
        Ok(())
    }

    /// What the daemon has accepted.
    pub(super) fn declared_catalog(&self) -> Result<EngineCatalog, Refusal> {
        self.declared_routing().map(|(catalog, _)| catalog)
    }

    pub(super) fn declared_routing(
        &self,
    ) -> Result<(EngineCatalog, Option<OnlineVoiceModel>), Refusal> {
        let unavailable = || internal_error("declared facts unavailable");
        let declared = self.declared.read().map_err(|_| unavailable())?;
        let voice_message = self.voice_message.read().map_err(|_| unavailable())?;
        Ok((
            catalog_of(&declared, &voice_message.preferred),
            voice_message.online_model,
        ))
    }

    /// Declares what [`Self::initialize`] found, for a module that registered without
    /// engines. What the daemon hasn't accepted doesn't count as declared, so
    /// [`Self::run`] tries it again.
    pub async fn declare(&self) -> Result<EngineCatalog, Refusal> {
        self.declared
            .write()
            .map_err(|_| internal_error("declared facts unavailable"))?
            .clear();
        self.recompute().await?;
        self.declared_catalog()
    }

    pub fn declared(&self) -> Arc<RwLock<Vec<EngineBinding>>> {
        self.declared.clone()
    }

    pub fn set_module_handle(&self, handle: ModuleHandle) {
        self.publisher.set_handle(handle);
    }

    pub fn snapshot(&self) -> Result<EngineSetSnapshot, Refusal> {
        let inventory = self.inventory.snapshot();
        self.snapshot_with(&inventory)
    }

    fn remember_availability(&self, snapshot: &EngineSetSnapshot) -> Result<(), Refusal> {
        *self
            .availability
            .write()
            .map_err(|_| internal_error("engine availability unavailable"))? =
            Some(snapshot.availability.clone());
        Ok(())
    }

    pub(super) fn availability(&self) -> Result<EngineAvailability, Refusal> {
        self.availability
            .read()
            .ok()
            .and_then(|snapshot| snapshot.clone())
            .ok_or_else(|| internal_error("engine availability unavailable"))
    }

    /// Explain an omitted binding using the same exclusions reported in health.
    pub(crate) fn unoffered_reason(
        &self,
        kind: &Kind,
        model: &str,
        provider: Option<&str>,
    ) -> Option<(&str, &'static str)> {
        let mut rows = self.rows.iter().filter(|row| {
            row.engine.kind == *kind
                && row.engine.model == model
                && provider.is_none_or(|provider| row.engine.provider == provider)
        });
        let row = rows.next()?;
        // A submit has no provider field. Don't attribute a refusal to one
        // provider when more than one has a model of that name and kind.
        if rows.next().is_some() {
            return None;
        }
        let provider = row.engine.provider.as_str();
        let snapshot = self.snapshot().ok()?;
        if !crate::describe::serves_kind(kind) {
            return Some((provider, "no_catalog"));
        }
        let reason = snapshot
            .availability
            .engines
            .into_iter()
            .find(|engine| {
                engine.kind == *kind && engine.provider == provider && engine.model == model
            })?
            .unavailable?;
        let reason = match reason {
            UnavailableReason::KeysUnread => "keys_unread",
            UnavailableReason::NoActiveKey | UnavailableReason::UnusableKey => {
                crate::vault::CREDENTIAL_UNAVAILABLE_REASON
            }
            UnavailableReason::KeyHostMismatch => "credential_scope_mismatch",
            UnavailableReason::SwitchedOff => colliculus_core::usage::trials::SWITCHED_OFF_REASON,
            UnavailableReason::CatalogWithdrawn => crate::catalog::WITHDRAWN_REASON,
            UnavailableReason::TrustUnknown => crate::catalog::UNCHECKED_REASON,
            UnavailableReason::Unpriced => "unpriced",
            UnavailableReason::Decommissioned => "decommissioned",
            _ => "no_catalog",
        };
        Some((provider, reason))
    }

    fn snapshot_with(&self, inventory: &InventorySnapshot) -> Result<EngineSetSnapshot, Refusal> {
        let mut runnable = Vec::new();
        let mut unpriced = Vec::new();
        let mut unavailable = Vec::new();
        let mut switches = std::collections::BTreeSet::new();
        let mut untried = Vec::new();
        let mut engine_switched_off = false;
        let mut availability_rows = Vec::new();
        let trials = self
            .catalog
            .trials()
            .map_err(|error| error.into_refusal(internal_error("engine trials unavailable")))?;
        let trust = self.catalog.trust();
        for row in &self.rows {
            // Inventory may include kinds whose operations are not served yet.
            // Pricing and credentials alone must not advertise those engines.
            if !crate::describe::serves_kind(&row.engine.kind) {
                unavailable.push((
                    format!("{}/{}", row.engine.provider, row.engine.model),
                    "engine kind is not served",
                ));
                continue;
            }
            let id = format!("{}/{}", row.engine.provider, row.engine.model);
            availability_rows.push(EngineAvailabilityRow {
                kind: row.engine.kind.clone(),
                provider: row.engine.provider.clone(),
                model: row.engine.model.clone(),
                local: row.engine.local,
                unavailable: None,
            });
            let availability_row = availability_rows.last_mut().unwrap();
            let mut skip = |reason: UnavailableReason| {
                availability_row.unavailable = Some(reason);
                engine_switched_off |= reason == UnavailableReason::SwitchedOff;
                unavailable.push((id.clone(), reason.text()));
            };
            let trial = trials.get(&(row.engine.provider.clone(), row.engine.model.clone()));
            let switched_off = trial == Some(&Trial::SwitchedOff);
            if switched_off {
                switches.insert((row.engine.provider.clone(), row.engine.model.clone()));
            }
            if row.engine.local {
                if switched_off {
                    skip(UnavailableReason::SwitchedOff);
                } else {
                    runnable.push(row.engine.clone().into());
                }
                continue;
            }
            // Without the catalog no cloud engine can run, whatever keys exist.
            if let Some(reason) = trust_reason(&trust) {
                skip(reason);
                continue;
            }
            let reason = match inventory.provider_keys(&row.engine.provider) {
                ProviderKeys::Unread => Some(UnavailableReason::KeysUnread),
                ProviderKeys::None => Some(UnavailableReason::NoActiveKey),
                ProviderKeys::Unusable(_) => Some(UnavailableReason::UnusableKey),
                ProviderKeys::Usable => None,
            };
            if let Some(reason) = reason {
                skip(reason);
                continue;
            }
            if switched_off {
                skip(UnavailableReason::SwitchedOff);
                continue;
            }
            let record = match self
                .catalog
                .record_with_diagnosis(&row.engine.provider, &row.engine.model)
            {
                Ok(Some(record)) => record,
                Ok(None) => {
                    skip(UnavailableReason::CatalogUnread);
                    continue;
                }
                Err(CatalogReadError::Catalog(CatalogError::Outdated)) => {
                    skip(UnavailableReason::CatalogOutdated);
                    continue;
                }
                Err(CatalogReadError::Catalog(CatalogError::Withdrawn)) => {
                    skip(UnavailableReason::CatalogWithdrawn);
                    continue;
                }
                Err(CatalogReadError::Catalog(CatalogError::TrustUnknown)) => {
                    skip(UnavailableReason::TrustUnknown);
                    continue;
                }
                Err(error) => {
                    return Err(error.into_refusal(internal_error("catalog store unavailable")))
                }
            };
            let CatalogValue::Entry(entry) = record.value else {
                skip(UnavailableReason::ModelUnknown);
                continue;
            };
            if entry.decommissioned {
                skip(UnavailableReason::Decommissioned);
                continue;
            }
            let missing: Vec<_> = row
                .rate_keys
                .iter()
                .filter(|key| !entry.is_priced(key))
                .collect();
            for key in &missing {
                unpriced.push(UnpricedEngine {
                    provider: row.engine.provider.clone(),
                    model: row.engine.model.clone(),
                    kind: row.engine.kind.clone(),
                    billing_unit: (*key).clone(),
                });
            }
            if !missing.is_empty() {
                skip(UnavailableReason::Unpriced);
                continue;
            }
            let Some(base) = entry.wire_api else {
                skip(UnavailableReason::NoHttpsAddress);
                continue;
            };
            let Ok(url) = reqwest::Url::parse(&request_url(&base, row)) else {
                skip(UnavailableReason::InvalidAddress);
                continue;
            };
            // A copy that an older version saved can still hold such an address.
            if !may_carry_key(&url) {
                skip(UnavailableReason::NoHttpsAddress);
                continue;
            }
            let catalog_provider = row.engine.provider.as_str();
            let account_provider = url.host_str().and_then(|host| {
                preferred_account_provider(
                    catalog_provider,
                    inventory
                        .usable_keys(catalog_provider)
                        .filter(|key| key.allows_host(catalog_provider, host))
                        .flat_map(|key| key.account_providers(catalog_provider)),
                )
            });
            if let Some(account_provider) = account_provider {
                runnable.push(EngineBinding {
                    engine: row.engine.clone(),
                    account_provider: account_provider.into(),
                    video_reference_count: row.video_reference_count,
                });
                if trial.is_none() {
                    untried.push(id);
                }
            } else {
                skip(UnavailableReason::KeyHostMismatch);
            }
        }
        let Offer {
            model,
            engines,
            mut preferred,
            missing,
            models,
            automatic,
        } = self
            .local_speech
            .as_ref()
            .map(|local_speech| local_speech.offer())
            .unwrap_or_else(|| Offer {
                models: LocalSpeechModel::ALL
                    .into_iter()
                    .map(|model| (model, Some(UnavailableReason::NotInstalled)))
                    .collect(),
                ..Offer::default()
            });
        let mut automatic_route = None;
        for (model, reason) in models {
            let pair = (LOCAL_PROVIDER.to_owned(), model.id().to_owned());
            let unavailable = reason.or_else(|| {
                (trials.get(&pair) == Some(&Trial::SwitchedOff))
                    .then_some(UnavailableReason::SwitchedOff)
            });
            if unavailable.is_none() && Some(model) == automatic {
                automatic_route = Some(model.route());
            }
            availability_rows.push(EngineAvailabilityRow {
                kind: Kind::Transcribe,
                provider: pair.0,
                model: pair.1,
                local: true,
                unavailable,
            });
        }
        for engine in engines {
            let trial = trials.get(&(engine.provider.clone(), engine.model.clone()));
            if trial == Some(&Trial::SwitchedOff) {
                switches.insert((engine.provider.clone(), engine.model.clone()));
                engine_switched_off = true;
                unavailable.push((
                    format!("{}/{}", engine.provider, engine.model),
                    UnavailableReason::SwitchedOff.text(),
                ));
            } else {
                runnable.push(engine.into());
            }
        }
        unavailable.extend(missing);
        preferred.retain(|model| {
            runnable.iter().any(|binding| {
                binding.engine.local
                    && binding.engine.kind == Kind::Transcribe
                    && binding.engine.model == *model
            })
        });
        let (picked, online_voice_model) = match model {
            VoiceMessageModel::Online(model) => (Some(model.route()), Some(model)),
            VoiceMessageModel::Local(model) => (Some(model.route()), None),
            _ => (None, None),
        };
        let voice_message_unavailable = picked.and_then(|route| {
            unavailable
                .iter()
                .find(|(engine, _)| engine == route)
                .cloned()
        });
        unpriced.sort_by(|a, b| {
            (&a.provider, &a.model, &a.billing_unit).cmp(&(&b.provider, &b.model, &b.billing_unit))
        });
        availability_rows.sort_by(|a, b| {
            (a.kind.as_str(), &a.provider, &a.model).cmp(&(b.kind.as_str(), &b.provider, &b.model))
        });
        availability_rows
            .dedup_by(|a, b| a.kind == b.kind && a.provider == b.provider && a.model == b.model);
        Ok(EngineSetSnapshot {
            runnable,
            preferred,
            online_voice_model,
            voice_message_unavailable,
            unpriced,
            unavailable,
            engine_switched_off,
            availability: EngineAvailability {
                engines: availability_rows,
                automatic: automatic_route,
            },
            switched_off: switches,
            untried,
        })
    }

    async fn recompute(&self) -> Result<EngineSetSnapshot, Refusal> {
        // Serialize publications so a slower acknowledgement cannot replace a
        // newer set. The facts lock itself is never held across the RPC.
        let mut unsupported = self.unsupported.lock().await;
        let snapshot = self.snapshot()?;
        self.remember_availability(&snapshot)?;
        let changed = {
            let unavailable = || internal_error("declared facts unavailable");
            let declared = self.declared.read().map_err(|_| unavailable())?;
            let voice_message = self.voice_message.read().map_err(|_| unavailable())?;
            *declared != snapshot.runnable
                || voice_message.preferred != snapshot.preferred
                || voice_message.online_model != snapshot.online_voice_model
        };
        if !*unsupported && (changed || self.publisher.unannounced()) {
            let catalog = catalog_of(&snapshot.runnable, &snapshot.preferred);
            match self
                .publisher
                .publish(&catalog, snapshot.online_voice_model)
                .await
            {
                PublishResult::Accepted => self.accept(&snapshot)?,
                PublishResult::NotSupported => *unsupported = true,
                PublishResult::Retry => {}
            }
        }
        Ok(snapshot)
    }

    fn refresh_all(&self) {
        for row in &self.rows {
            drop(self.catalog.trigger(row));
        }
    }

    /// A keyed engine whose catalog was never read successfully, as on a fresh
    /// install while the catalog is still fetching its first release, retries
    /// on a short timer so it does not stay unavailable until the hourly
    /// refresh. A bus wake may arrive sooner, but the module must not depend
    /// on one.
    fn refresh_unread(&self) {
        let inventory = self.inventory.snapshot();
        for row in &self.rows {
            if !row.engine.local
                && inventory.has_usable_key(&row.engine.provider)
                && matches!(
                    self.catalog.record(&row.engine.provider, &row.engine.model),
                    Ok(None)
                )
            {
                drop(self.catalog.trigger(row));
            }
        }
    }

    /// Trust under a new id covers none of the saved copies, so once the
    /// catalog is verified again every row is read under that id.
    fn refresh_for_trust(&self, trust: &TrustCheck) {
        let Some(id) = trust.verified_id() else {
            return;
        };
        {
            let mut read_for = self.read_for.lock().expect("catalog trust id poisoned");
            if read_for.as_deref() == Some(id) {
                return;
            }
            *read_for = Some(id.to_owned());
        }
        self.refresh_all();
    }

    /// The event only says that the trust file changed; `run` acts on what the
    /// file says.
    pub(super) async fn trust_from_bus(&self) {
        self.catalog.refresh_trust().await;
    }

    pub(super) async fn refresh_from_bus(&self) {
        let tickets: Vec<_> = self
            .rows
            .iter()
            .map(|row| self.catalog.trigger(row))
            .collect();
        for ticket in tickets {
            if let Err(error) = ticket.wait().await {
                tracing::info!(
                    ?error,
                    "catalog bus refresh failed; hourly backstop retained"
                );
            }
        }
    }

    /// Dropping this future closes the inventory watch; catalog reads remain bounded.
    pub async fn run(&self) -> Result<(), Refusal> {
        let mut inventory = self.inventory.subscribe();
        let mut cache = self.catalog.subscribe();
        let switched_off = self.catalog.engine_switched_off();
        let mut trust = self.catalog.trust_changes();
        trust.mark_unchanged();
        let mut local_changes = self
            .local_speech
            .as_ref()
            .map(|local_speech| local_speech.changes());
        let hour = Duration::from_secs(3_600);
        let mut hourly = tokio::time::interval_at(tokio::time::Instant::now() + hour, hour);
        hourly.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut unread =
            tokio::time::interval_at(tokio::time::Instant::now() + UNREAD_RETRY, UNREAD_RETRY);
        unread.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let monitor = async {
            self.recompute().await?;
            self.refresh_for_trust(&self.catalog.trust());
            loop {
                tokio::select! {
                    changed = inventory.changed() => {
                        changed.map_err(|_| internal_error("inventory subscription closed"))?;
                        self.recompute().await?;
                        self.refresh_all();
                    }
                    changed = cache.changed() => {
                        changed.map_err(|_| internal_error("catalog subscription closed"))?;
                        self.recompute().await?;
                    }
                    changed = trust.changed() => {
                        changed.map_err(|_| internal_error("catalog trust subscription closed"))?;
                        let current = trust.borrow_and_update().clone();
                        self.recompute().await?;
                        self.refresh_for_trust(&current);
                    }
                    () = switched_off.notified() => {
                        self.recompute().await?;
                    }
                    () = local_change(&mut local_changes) => {
                        self.recompute().await?;
                    }
                    _ = hourly.tick() => self.refresh_all(),
                    _ = unread.tick() => {
                        self.refresh_unread();
                        // Declares again what the daemon didn't confirm.
                        self.recompute().await?;
                    }
                }
            }
        };
        let watch_trust = async {
            loop {
                let check = self.catalog.refresh_trust().await;
                // At startup Model Catalog can come up after this module; ask
                // again sooner while nothing is known.
                tokio::time::sleep(if check == TrustCheck::Unknown {
                    UNREAD_RETRY
                } else {
                    TRUST_CHECK
                })
                .await;
            }
        };
        let watch_local_models = async {
            match &self.local_speech {
                Some(local_speech) => local_speech.run().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            result = monitor => result,
            () = watch_trust => Ok(()),
            () = watch_local_models => Ok(()),
            _ = self.inventory.run(self.vault.clone()) => Ok(()),
        }
    }
}

fn catalog_of(engines: &[EngineBinding], preferred: &[String]) -> EngineCatalog {
    EngineCatalog::from_engines(engines.iter().map(EngineBinding::declaration).collect())
        .prefer_local_transcription(preferred)
}

/// Never comes back if there is no Local AI Engine to watch.
async fn local_change(changes: &mut Option<tokio::sync::watch::Receiver<()>>) {
    let changed = match changes {
        Some(changes) => changes.changed().await,
        None => std::future::pending().await,
    };
    if changed.is_err() {
        std::future::pending::<()>().await;
    }
}

pub(super) fn trust_reason(trust: &TrustCheck) -> Option<UnavailableReason> {
    if trust.is_withdrawn() {
        Some(UnavailableReason::CatalogWithdrawn)
    } else if *trust == TrustCheck::Unknown {
        Some(UnavailableReason::TrustUnknown)
    } else {
        None
    }
}

pub(super) fn is_platform_account(catalog_provider: &str, account_provider: &str) -> bool {
    catalog_provider == "openai" && account_provider == "openai-platform"
}

pub(super) fn preferred_account_provider<'a>(
    catalog_provider: &str,
    accounts: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    // Media requests carry a model and decision id, not a provider, so routing
    // gets one provider per model. Keep `openai-platform` ahead of the legacy
    // `openai` mapping when both point to the same catalog provider.
    accounts.into_iter().min_by_key(|&id| {
        (
            !is_platform_account(catalog_provider, id),
            id != catalog_provider,
            id,
        )
    })
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

#[cfg(all(test, feature = "test-fakes"))]
pub(super) use tests::fully_declared_handler;
#[cfg(test)]
#[path = "tests/kling_catalog.rs"]
pub(super) mod kling_catalog;
