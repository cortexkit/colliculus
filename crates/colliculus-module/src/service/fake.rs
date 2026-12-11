//! Injected remote engines use stored catalog answers instead of contacting Fusiform.

use crate::catalog::{fake::RecordingCatalog, CatalogService};
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue},
    store::Store,
};
use colliculus_engines::rows::{EngineBases, EngineRow};
use std::sync::{Arc, Mutex};

/// OpenAI and Google fixtures omit descriptors to exercise compiled authentication.
/// The routing fake admits one shared credential, so mixed sets containing those
/// providers and descriptor-mode providers are not covered by this helper.
pub async fn synthetic_inventory(
    vault: &crate::peers::fake::RecordingVault,
    rows: &[EngineRow],
) -> crate::vault::VaultInventory {
    use crate::{
        peers::fake::VaultListReply,
        vault::{ListedKey, ScopedVault, VaultInventory},
    };
    use colliculus_engines::engine::{AuthDescriptor, AuthScheme, KeyDescriptor};
    let keys = rows
        .iter()
        .map(|row| ListedKey {
            credential_id: "fixture-credential".into(),
            provider_ids: vec![row.engine.provider.clone()],
            fusiform_provider_id: None,
            usable: true,
            hosts: colliculus_engines::rows::seed_wire_api(&row.engine.provider)
                .is_none()
                .then(|| vec!["127.0.0.1".into()]),
        })
        .collect();
    if rows
        .iter()
        .any(|row| colliculus_engines::rows::seed_wire_api(&row.engine.provider).is_none())
    {
        vault.set_default_descriptor(KeyDescriptor {
            auth: Some(AuthDescriptor {
                header: "Authorization".into(),
                scheme: AuthScheme::Bearer,
            }),
            hosts: Some(vec!["127.0.0.1".into()]),
            invalid_key: None,
        });
    } else {
        vault.set_default_descriptor(KeyDescriptor::default());
    }
    vault.script_list(vec![VaultListReply::Entries(keys)]);
    let inventory = VaultInventory::default();
    inventory
        .refresh(&ScopedVault::new(Arc::new(vault.clone())))
        .await;
    inventory
}

pub fn synthetic_catalog(
    store: Arc<Mutex<Store>>,
    rows: &[EngineRow],
    bases: &dyn EngineBases,
) -> Arc<CatalogService> {
    let source = Arc::new(RecordingCatalog::default());
    for row in rows {
        let base = bases
            .base(&row.engine.kind, &row.engine.provider, &row.engine.model)
            .expect("synthetic engine base");
        source.set_priced(row, &base);
        let answer = CatalogAnswer {
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some(base),
                price_states: row
                    .rate_keys
                    .iter()
                    .map(|key| (key.clone(), "priced".into()))
                    .collect(),
            }),
        };
        apply(
            &store.lock().unwrap(),
            &row.engine.provider,
            &row.engine.model,
            &answer,
        )
        .expect("synthetic catalog entry");
    }
    Arc::new(CatalogService::new(store, source))
}
