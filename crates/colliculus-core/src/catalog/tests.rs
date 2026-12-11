use super::*;

fn entry(timestamp: Option<i64>, state: &str) -> CatalogAnswer {
    CatalogAnswer {
        resolved_at_ms: timestamp,
        value: CatalogValue::Entry(CatalogEntry {
            pricing: Default::default(),
            decommissioned: false,
            wire_api: Some("https://catalog.example/v1".into()),
            price_states: BTreeMap::from([("rate.input".into(), state.into())]),
        }),
    }
}

fn tombstone(timestamp: Option<i64>) -> CatalogAnswer {
    CatalogAnswer {
        resolved_at_ms: timestamp,
        value: CatalogValue::Tombstone,
    }
}

fn open(path: &std::path::Path) -> Store {
    let mut store = Store::open(path).unwrap();
    store.migrate(migrations()).unwrap();
    store
}

#[test]
fn unpriced_answer_replaces_priced_and_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let store = open(&path);
    assert!(apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap());
    assert!(apply(&store, "provider", "model", &entry(Some(20), "unpriced")).unwrap());
    drop(store);
    let store = open(&path);
    assert_eq!(
        record(&store, "provider", "model").unwrap().unwrap(),
        CatalogRecord {
            resolved_at_ms: 20,
            value: entry(None, "unpriced").value
        }
    );
    assert!(!apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap());
}

#[test]
fn tombstone_rejects_older_price_across_restart_and_newer_price_restores() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let store = open(&path);
    apply(&store, "provider", "model", &tombstone(Some(20))).unwrap();
    assert!(!apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap());
    drop(store);
    let store = open(&path);
    assert_eq!(
        record(&store, "provider", "model").unwrap().unwrap(),
        CatalogRecord {
            resolved_at_ms: 20,
            value: CatalogValue::Tombstone
        }
    );
    assert!(!apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap());
    assert!(apply(&store, "provider", "model", &entry(Some(30), "priced")).unwrap());
    drop(store);
    assert_eq!(
        record(&open(&path), "provider", "model")
            .unwrap()
            .unwrap()
            .resolved_at_ms,
        30
    );
}

#[test]
fn missing_and_negative_timestamps_inherit_or_start_at_zero() {
    for timestamp in [None, Some(-1)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("catalog.sqlite");
        let store = open(&path);
        apply(&store, "provider", "model", &tombstone(timestamp)).unwrap();
        drop(store);
        let store = open(&path);
        assert_eq!(
            record(&store, "provider", "model").unwrap().unwrap(),
            CatalogRecord {
                resolved_at_ms: 0,
                value: CatalogValue::Tombstone
            }
        );
        apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap();
        apply(&store, "provider", "model", &tombstone(timestamp)).unwrap();
        assert_eq!(
            record(&store, "provider", "model").unwrap().unwrap(),
            CatalogRecord {
                resolved_at_ms: 10,
                value: CatalogValue::Tombstone
            }
        );
    }
}

#[test]
fn old_cached_entry_without_decommissioned_fact_stays_live() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let store = open(&path);
    store.connection().execute(
        "INSERT INTO catalog_records (provider, model, resolved_at_ms, answer_json) VALUES (?1, ?2, 10, ?3)",
        params!["provider", "model", r#"{"Entry":{"wire_api":"https://catalog.example/v1","price_states":{"rate.input":"priced"}}}"#],
    ).unwrap();
    drop(store);
    let CatalogValue::Entry(entry) = record(&open(&path), "provider", "model")
        .unwrap()
        .unwrap()
        .value
    else {
        panic!("expected entry")
    };
    assert!(!entry.decommissioned);
    assert!(entry.is_priced("rate.input"));
}

#[test]
fn identity_is_provider_and_model_and_equal_timestamp_replaces() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(migrations()).unwrap();
    store.migrate(migrations()).unwrap();
    assert!(record(&store, "first", "model").unwrap().is_none());
    apply(&store, "first", "model", &entry(Some(10), "priced")).unwrap();
    apply(&store, "second", "model", &tombstone(Some(20))).unwrap();
    apply(&store, "first", "other", &entry(None, "stated_zero")).unwrap();
    assert!(apply(&store, "first", "model", &entry(Some(10), "unpriced")).unwrap());
    let records: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM catalog_records", [], |row| row.get(0))
        .unwrap();
    assert_eq!(records, 3);
    assert_eq!(
        record(&store, "second", "model").unwrap().unwrap().value,
        CatalogValue::Tombstone
    );
    let CatalogValue::Entry(entry) = record(&store, "first", "other").unwrap().unwrap().value
    else {
        panic!("expected entry")
    };
    assert!(entry.is_priced("rate.input"));
    assert!(!entry.is_priced("rate.absent"));
}
