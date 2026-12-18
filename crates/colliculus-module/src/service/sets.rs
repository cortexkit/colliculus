//! Live eligibility replaces declared facts only after the daemon accepts it.

use super::internal_error;
use crate::{
    catalog::{CatalogService, CatalogValue},
    config::DEFAULT_CALL_MODEL,
    describe::EngineCatalog,
    vault::{InventorySnapshot, VaultInventory, VaultService},
};
use async_trait::async_trait;
use colliculus_core::jobs::EngineBinding;
use colliculus_engines::rows::{request_url, EngineRow};
use cortexkit_role_media::{
    describe::{Engine, Kind},
    errors::Refusal,
};
use serde::Serialize;
use std::{
    sync::{Arc, OnceLock, RwLock},
    time::Duration,
};
use subc_client_rs::{CatalogUpdateError, ModuleHandle};

const UNREAD_RETRY: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishResult {
    Accepted,
    NotSupported,
    Retry,
}

/// Publication must acknowledge the complete replacement before facts switch.
#[async_trait]
pub trait EngineSetPublisher: Send + Sync {
    async fn publish(&self, engines: Vec<Engine>) -> PublishResult;
    fn set_handle(&self, _handle: ModuleHandle) {}
}

#[derive(Default)]
pub struct LivePublisher {
    handle: OnceLock<ModuleHandle>,
    call_model: OnceLock<String>,
}

impl LivePublisher {
    /// Managed settings arrive after HELLO. Keep the bootstrap ladder unless the
    /// daemon acknowledges the replacement, and then retain it on every refresh.
    pub(super) async fn activate_call_model(
        &self,
        call_model: &str,
        catalog: &EngineCatalog,
    ) -> Result<(), &'static str> {
        if call_model == DEFAULT_CALL_MODEL {
            return Ok(());
        }
        match self.publish_for(catalog, call_model).await {
            PublishResult::Accepted => {
                let _ = self.call_model.set(call_model.to_owned());
                Ok(())
            }
            PublishResult::NotSupported => Err("call_model_update_unsupported"),
            PublishResult::Retry => Err("call_model_update_unconfirmed"),
        }
    }

    async fn publish_for(&self, catalog: &EngineCatalog, call_model: &str) -> PublishResult {
        let Some(handle) = self.handle.get() else {
            return PublishResult::Retry;
        };
        let Ok(declarations) = super::manifest::role_declarations(catalog, call_model) else {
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

    async fn publish(&self, engines: Vec<Engine>) -> PublishResult {
        self.publish_for(
            &EngineCatalog::from_engines(engines),
            self.call_model
                .get()
                .map_or(DEFAULT_CALL_MODEL, String::as_str),
        )
        .await
    }
}

pub struct UnsupportedPublisher;

#[async_trait]
impl EngineSetPublisher for UnsupportedPublisher {
    async fn publish(&self, _engines: Vec<Engine>) -> PublishResult {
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
    pub unpriced: Vec<UnpricedEngine>,
    /// Each compiled engine that is not runnable now, as `provider/model` with
    /// the first reason found, so an operator can tell from health alone why an
    /// engine is missing from the declaration.
    pub unavailable: Vec<(String, &'static str)>,
}

/// Shared live inputs also remain available to checks on recovered jobs.
pub struct EngineSets {
    pub inventory: VaultInventory,
    pub catalog: Arc<CatalogService>,
    rows: Vec<EngineRow>,
    vault: Arc<dyn VaultService>,
    publisher: Arc<dyn EngineSetPublisher>,
    declared: Arc<RwLock<Vec<EngineBinding>>>,
    unsupported: tokio::sync::Mutex<bool>,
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
            unsupported: tokio::sync::Mutex::new(false),
        }
    }

    /// Source failures leave unknown inventory or the last durable catalog record.
    pub async fn initialize(&self) -> Result<EngineCatalog, Refusal> {
        self.inventory.refresh(self.vault.as_ref()).await;
        let inventory = self.inventory.snapshot();
        let reads = self
            .rows
            .iter()
            .filter(|row| inventory.has_usable_key(&row.engine.provider))
            .map(|row| self.catalog.trigger(row).wait());
        futures_util::future::join_all(reads).await;
        let engines = self.snapshot()?.runnable;
        let facts = engines.iter().map(EngineBinding::declaration).collect();
        *self
            .declared
            .write()
            .map_err(|_| internal_error("declared facts unavailable"))? = engines;
        Ok(EngineCatalog::from_engines(facts))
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

    fn snapshot_with(&self, inventory: &InventorySnapshot) -> Result<EngineSetSnapshot, Refusal> {
        let mut runnable = Vec::new();
        let mut unpriced = Vec::new();
        let mut unavailable = Vec::new();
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
            if row.engine.local {
                runnable.push(row.engine.clone().into());
                continue;
            }
            let id = format!("{}/{}", row.engine.provider, row.engine.model);
            let mut skip = |reason: &'static str| unavailable.push((id.clone(), reason));
            if !inventory.has_usable_key(&row.engine.provider) {
                skip(if matches!(inventory, InventorySnapshot::Unknown) {
                    "vault key list not read yet"
                } else {
                    "no active key mapped to this provider"
                });
                continue;
            }
            let Some(record) = self
                .catalog
                .record(&row.engine.provider, &row.engine.model)
                .map_err(|_| internal_error("catalog store unavailable"))?
            else {
                skip("no catalog read has succeeded");
                continue;
            };
            let CatalogValue::Entry(entry) = record.value else {
                skip("catalog has no such model");
                continue;
            };
            if entry.decommissioned {
                skip("decommissioned");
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
                skip("a rate key is unpriced");
                continue;
            }
            let Some(base) = entry.wire_api else {
                skip("catalog serves no wire.api");
                continue;
            };
            let Ok(url) = reqwest::Url::parse(&request_url(&base, row)) else {
                skip("catalog wire.api is not a valid URL");
                continue;
            };
            let catalog_provider = row.engine.provider.as_str();
            let account_provider = url.host_str().and_then(|host| {
                inventory
                    .usable_keys(catalog_provider)
                    .filter(|key| key.allows_host(catalog_provider, host))
                    .flat_map(|key| key.account_providers(catalog_provider))
                    // Media requests carry a model and decision id, not a provider.
                    // Prefer the new OpenAI account so the row has one routing identity
                    // even while the vault contains both kinds of key.
                    .min_by_key(|&id| {
                        (
                            !(catalog_provider == "openai" && id == "openai-platform"),
                            id != catalog_provider,
                            id,
                        )
                    })
            });
            if let Some(account_provider) = account_provider {
                runnable.push(EngineBinding {
                    engine: row.engine.clone(),
                    account_provider: account_provider.into(),
                });
            } else {
                skip("no key allows the wire.api host");
            }
        }
        unpriced.sort_by(|a, b| {
            (&a.provider, &a.model, &a.billing_unit).cmp(&(&b.provider, &b.model, &b.billing_unit))
        });
        Ok(EngineSetSnapshot {
            runnable,
            unpriced,
            unavailable,
        })
    }

    async fn recompute(&self) -> Result<EngineSetSnapshot, Refusal> {
        // Serialize publications so a slower acknowledgement cannot replace a
        // newer set. The facts lock itself is never held across the RPC.
        let mut unsupported = self.unsupported.lock().await;
        let snapshot = self.snapshot()?;
        if !*unsupported
            && *self
                .declared
                .read()
                .map_err(|_| internal_error("declared facts unavailable"))?
                != snapshot.runnable
        {
            let facts = snapshot
                .runnable
                .iter()
                .map(EngineBinding::declaration)
                .collect();
            match self.publisher.publish(facts).await {
                PublishResult::Accepted => {
                    *self
                        .declared
                        .write()
                        .map_err(|_| internal_error("declared facts unavailable"))? =
                        snapshot.runnable.clone();
                }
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
        let hour = Duration::from_secs(3_600);
        let mut hourly = tokio::time::interval_at(tokio::time::Instant::now() + hour, hour);
        hourly.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut unread =
            tokio::time::interval_at(tokio::time::Instant::now() + UNREAD_RETRY, UNREAD_RETRY);
        unread.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let monitor = async {
            self.recompute().await?;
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
                    _ = hourly.tick() => self.refresh_all(),
                    _ = unread.tick() => self.refresh_unread(),
                }
            }
        };
        tokio::select! {
            result = monitor => result,
            _ = self.inventory.run(self.vault.clone()) => Ok(()),
        }
    }
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

#[cfg(all(test, feature = "test-fakes"))]
pub(super) use tests::fully_declared_handler;
