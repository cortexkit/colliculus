use super::{KeyChanges, ListedKey, VaultService};
use colliculus_core::budget::KeyList;
use futures_util::{future::BoxFuture, StreamExt};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep_until, timeout, Instant},
};

const READ_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST_RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum InventorySnapshot {
    #[default]
    Unknown,
    Known(Vec<ListedKey>),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ProviderKeys<'a> {
    Unread,
    None,
    Unusable(BTreeSet<&'a str>),
    Usable,
}

impl InventorySnapshot {
    pub(crate) fn provider_keys<'a>(&'a self, catalog_provider: &'a str) -> ProviderKeys<'a> {
        let Self::Known(keys) = self else {
            return ProviderKeys::Unread;
        };
        let mut accounts = BTreeSet::new();
        for key in keys {
            let mut providers = key.account_providers(catalog_provider).peekable();
            if providers.peek().is_none() {
                continue;
            }
            if key.usable {
                return ProviderKeys::Usable;
            }
            accounts.extend(providers);
        }
        if accounts.is_empty() {
            ProviderKeys::None
        } else {
            ProviderKeys::Unusable(accounts)
        }
    }

    pub fn usable_keys<'a>(
        &'a self,
        catalog_provider: &'a str,
    ) -> impl Iterator<Item = &'a ListedKey> {
        let keys = match self {
            Self::Unknown => &[][..],
            Self::Known(keys) => keys.as_slice(),
        };
        keys.iter().filter(move |key| {
            key.usable && key.account_providers(catalog_provider).next().is_some()
        })
    }

    /// The usable keys that this account of the provider can be charged through.
    pub fn account_keys<'a>(
        &'a self,
        catalog_provider: &'a str,
        account_provider: &'a str,
    ) -> impl Iterator<Item = &'a ListedKey> {
        self.usable_keys(catalog_provider).filter(move |key| {
            key.account_providers(catalog_provider)
                .any(|id| id == account_provider)
        })
    }

    pub fn has_usable_key(&self, provider: &str) -> bool {
        self.provider_keys(provider) == ProviderKeys::Usable
    }
}

/// A failed read cannot erase the last authoritative metadata snapshot.
#[derive(Clone)]
pub struct VaultInventory {
    state: watch::Sender<InventorySnapshot>,
}

impl Default for VaultInventory {
    fn default() -> Self {
        Self {
            state: watch::channel(InventorySnapshot::Unknown).0,
        }
    }
}

impl KeyList for VaultInventory {
    fn only_key(&self, provider: &str, account_provider: &str) -> Option<String> {
        let snapshot = self.state.borrow();
        let mut ids = snapshot
            .account_keys(provider, account_provider)
            .map(|key| &key.credential_id);
        let only = ids.next()?;
        ids.all(|id| id == only).then(|| only.clone())
    }
}

impl VaultInventory {
    pub(crate) fn unread(&self) -> bool {
        matches!(*self.state.borrow(), InventorySnapshot::Unknown)
    }

    pub fn snapshot(&self) -> InventorySnapshot {
        self.state.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<InventorySnapshot> {
        self.state.subscribe()
    }

    /// Startup can await one bounded read before choosing its declared engines.
    pub async fn refresh(&self, vault: &dyn VaultService) -> bool {
        if let Ok(Ok(keys)) = timeout(READ_TIMEOUT, vault.list()).await {
            self.state.send_replace(InventorySnapshot::Known(keys));
            true
        } else {
            false
        }
    }

    /// The caller owns this future's lifetime. Dropping it also drops the watch.
    pub async fn run(&self, vault: Arc<dyn VaultService>) {
        let mut changes: Option<KeyChanges> = None;
        let mut opening: Option<BoxFuture<'static, Option<KeyChanges>>> = None;
        let mut reading: Option<BoxFuture<'static, Option<Vec<ListedKey>>>> = None;
        let mut watch_at = Instant::now();
        let mut watch_backoff = FIRST_RETRY;
        let mut list_at = Instant::now();
        let mut list_backoff = FIRST_RETRY;
        let mut list_pending = true;
        let mut dirty = false;

        loop {
            tokio::select! {
                biased;
                _ = sleep_until(watch_at), if changes.is_none() && opening.is_none() => {
                    let vault = vault.clone();
                    opening = Some(Box::pin(async move { timeout(READ_TIMEOUT, vault.watch()).await.ok()?.ok() }));
                }
                opened = async { opening.as_mut().expect("pending watch open").await }, if opening.is_some() => {
                    opening = None;
                    match opened {
                        Some(stream) => {
                            changes = Some(stream);
                            // A reopened stream may have missed arbitrarily many changes.
                            list_at = Instant::now();
                            list_pending = true;
                            dirty |= reading.is_some();
                        }
                        _ => {
                            watch_at = Instant::now() + watch_backoff;
                            watch_backoff = (watch_backoff * 2).min(MAX_RETRY);
                        }
                    }
                }
                _ = sleep_until(list_at), if list_pending && reading.is_none() => {
                    let vault = vault.clone();
                    reading = Some(Box::pin(async move { timeout(READ_TIMEOUT, vault.list()).await.ok()?.ok() }));
                    list_pending = false;
                }
                listed = async { reading.as_mut().expect("pending list read").await }, if reading.is_some() => {
                    reading = None;
                    if let Some(keys) = listed {
                        self.state.send_replace(InventorySnapshot::Known(keys));
                        list_backoff = FIRST_RETRY;
                    } else {
                        list_at = Instant::now() + list_backoff;
                        list_backoff = (list_backoff * 2).min(MAX_RETRY);
                        list_pending = true;
                    }
                    if dirty {
                        // Coalesce notices received during a read into one follow-up read.
                        dirty = false;
                        list_at = Instant::now();
                        list_pending = true;
                    }
                }
                notice = async { changes.as_mut().expect("active watch").next().await }, if changes.is_some() => {
                    if notice.is_some() {
                        // Sending the subscribe request alone does not confirm a healthy stream.
                        watch_backoff = FIRST_RETRY;
                        if reading.is_some() {
                            dirty = true;
                        } else {
                            list_at = Instant::now();
                            list_pending = true;
                        }
                    } else {
                        changes = None;
                        watch_at = Instant::now() + watch_backoff;
                        watch_backoff = (watch_backoff * 2).min(MAX_RETRY);
                    }
                }
            }
        }
    }
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;
