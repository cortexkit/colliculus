//! Live eligibility replaces declared facts only after the daemon accepts it.

use super::internal_error;
use crate::{
    catalog::{CatalogService, CatalogValue},
    describe::EngineCatalog,
    vault::{InventorySnapshot, VaultInventory, VaultService},
};
use async_trait::async_trait;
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
pub struct LivePublisher(OnceLock<ModuleHandle>);

#[async_trait]
impl EngineSetPublisher for LivePublisher {
    fn set_handle(&self, handle: ModuleHandle) {
        let _ = self.0.set(handle);
    }

    async fn publish(&self, engines: Vec<Engine>) -> PublishResult {
        let Some(handle) = self.0.get() else {
            return PublishResult::Retry;
        };
        let Ok(declarations) =
            super::manifest::role_declarations(&EngineCatalog::from_engines(engines))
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
    pub runnable: Vec<Engine>,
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
    declared: Arc<RwLock<Vec<Engine>>>,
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
        *self
            .declared
            .write()
            .map_err(|_| internal_error("declared facts unavailable"))? = engines.clone();
        Ok(EngineCatalog::from_engines(engines))
    }

    pub fn declared(&self) -> Arc<RwLock<Vec<Engine>>> {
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
                runnable.push(row.engine.clone());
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
            if url.host_str().is_some_and(|host| {
                inventory
                    .usable_keys(&row.engine.provider)
                    .any(|key| key.allows_host(host))
            }) {
                runnable.push(row.engine.clone());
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
            match self.publisher.publish(snapshot.runnable.clone()).await {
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
