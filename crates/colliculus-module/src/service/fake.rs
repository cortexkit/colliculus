//! Injected remote engines use stored catalog answers instead of contacting Fusiform.

use crate::catalog::{
    fake::{RecordingCatalog, ScriptedTrust},
    CatalogService,
};
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue, Pricing, Rate},
    store::{Store, StoreResult},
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
    synthetic_catalog_with_trust(store, rows, bases, ScriptedTrust::verified())
}

pub fn synthetic_catalog_with_trust(
    store: Arc<Mutex<Store>>,
    rows: &[EngineRow],
    bases: &dyn EngineBases,
    trust: Arc<ScriptedTrust>,
) -> Arc<CatalogService> {
    let source = seed_catalog(&store.lock().unwrap(), rows, bases).expect("synthetic catalog seed");
    Arc::new(CatalogService::new(store, Arc::new(source), trust))
}

/// A known price of zero for each rate, which is not the same as no price.
fn free(rate_keys: &[String]) -> Pricing {
    let zero = Rate {
        units: 0,
        exponent: 0,
        per: 1,
    };
    Pricing {
        usd: rate_keys
            .iter()
            .map(|key| (key.clone(), zero.clone()))
            .collect(),
        ..Default::default()
    }
}

fn seed_catalog(
    store: &Store,
    rows: &[EngineRow],
    bases: &dyn EngineBases,
) -> StoreResult<RecordingCatalog> {
    let source = RecordingCatalog::default();
    // One transaction keeps each harness startup from flushing the catalog once per row.
    let transaction = store.connection().unchecked_transaction()?;
    for row in rows {
        let base = bases
            .base(&row.engine.kind, &row.engine.provider, &row.engine.model)
            .expect("synthetic engine base");
        let answer = CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: free(&row.rate_keys),
                decommissioned: false,
                wire_api: Some(base),
                price_states: row
                    .rate_keys
                    .iter()
                    .map(|key| (key.clone(), "priced".into()))
                    .collect(),
            }),
        };
        apply(store, &row.engine.provider, &row.engine.model, &answer)?;
        source.set(&row.engine.provider, &row.engine.model, answer);
    }
    transaction.commit()?;
    Ok(source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use colliculus_core::catalog::{migrations, record};
    use cortexkit_role_media::describe::{Engine, Kind, LatencyClass};

    #[test]
    fn synthetic_catalog_seed_rolls_back_all_rows_on_error() {
        let mut store = Store::in_memory().unwrap();
        store.migrate(migrations()).unwrap();
        let facts = ["first", "second"].map(|model| {
            Engine::new(
                Kind::Synthesize,
                "fixture".into(),
                model.into(),
                false,
                vec!["audio/wav".into()],
                LatencyClass::Batch,
            )
        });
        let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&facts);
        store
            .connection()
            .execute_batch(
                "CREATE TRIGGER reject_second BEFORE INSERT ON catalog_records
             WHEN NEW.model = 'second' BEGIN SELECT RAISE(ABORT, 'rejected fixture'); END;",
            )
            .unwrap();

        let Err(error) = seed_catalog(&store, &rows, bases.as_ref()) else {
            panic!("the second row should fail to seed");
        };
        assert!(error.to_string().contains("rejected fixture"));
        assert!(
            record(&store, "fixture", "first").unwrap().is_none(),
            "the first row must not have committed on its own"
        );

        store
            .connection()
            .execute_batch("DROP TRIGGER reject_second")
            .unwrap();
        seed_catalog(&store, &rows, bases.as_ref()).unwrap();
        for model in ["first", "second"] {
            assert!(record(&store, "fixture", model).unwrap().is_some());
        }
    }
}
