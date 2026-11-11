//! Injected remote engines use stored catalog answers instead of contacting Fusiform.

use crate::catalog::{fake::RecordingCatalog, CatalogService};
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry, CatalogValue},
    store::Store,
};
use colliculus_engines::rows::{EngineBases, EngineRow};
use std::sync::{Arc, Mutex};

pub fn synthetic_catalog(
    store: Arc<Mutex<Store>>,
    rows: &[EngineRow],
    bases: &dyn EngineBases,
) -> Arc<CatalogService> {
    let source = Arc::new(RecordingCatalog::default());
    for row in rows {
        let base = bases
            .base(&row.engine.provider, &row.engine.model)
            .expect("synthetic engine base");
        source.set_priced(row, &base);
        let answer = CatalogAnswer {
            resolved_at_ms: Some(0),
            value: CatalogValue::Entry(CatalogEntry {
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
