use super::*;

fn entry(timestamp: Option<i64>, state: &str) -> CatalogAnswer {
    CatalogAnswer {
        trust_id: None,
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
        trust_id: None,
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
            trust_id: None,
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
            trust_id: None,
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
                trust_id: None,
                resolved_at_ms: 0,
                value: CatalogValue::Tombstone
            }
        );
        apply(&store, "provider", "model", &entry(Some(10), "priced")).unwrap();
        apply(&store, "provider", "model", &tombstone(timestamp)).unwrap();
        assert_eq!(
            record(&store, "provider", "model").unwrap().unwrap(),
            CatalogRecord {
                trust_id: None,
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

fn under(id: Option<&str>, mut answer: CatalogAnswer) -> CatalogAnswer {
    answer.trust_id = id.map(str::to_owned);
    answer
}

#[test]
fn another_trust_id_replaces_whatever_the_timestamps_say_and_orders_afresh() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(migrations()).unwrap();
    let saved = || record(&store, "provider", "model").unwrap().unwrap();
    let apply = |answer| apply(&store, "provider", "model", &answer).unwrap();
    assert!(apply(entry(Some(30), "priced")));
    // From no id to a first one, and from one id to another.
    for (id, timestamp) in [("first", 20), ("second", 10)] {
        assert!(apply(under(Some(id), entry(Some(timestamp), "unpriced"))));
        assert_eq!(saved().trust_id.as_deref(), Some(id));
        assert_eq!(saved().resolved_at_ms, timestamp);
        // Within one id an older answer still loses.
        assert!(!apply(under(
            Some(id),
            entry(Some(timestamp - 1), "priced")
        )));
    }
    // A tombstone without a timestamp must not take the old period's, or it
    // would outrank the new period's real answers.
    assert!(apply(under(Some("third"), tombstone(None))));
    assert_eq!(saved().resolved_at_ms, 0);
    assert!(apply(under(Some("third"), entry(Some(5), "priced"))));
    assert_eq!(saved().resolved_at_ms, 5);
}

#[test]
fn the_previous_build_can_use_the_migrated_store_and_be_upgraded_again() {
    let mut store = Store::in_memory().unwrap();
    store.migrate(migrations()).unwrap();
    apply(
        &store,
        "provider",
        "model",
        &under(Some("first"), entry(Some(10), "priced")),
    )
    .unwrap();
    // The previous build's own migration list and statements.
    store.migrate(&migrations()[..1]).unwrap();
    for model in ["model", "new"] {
        store
            .connection()
            .execute(
                "INSERT INTO catalog_records (provider, model, resolved_at_ms, answer_json)
                 VALUES (?1, ?2, COALESCE(?3,
                     (SELECT resolved_at_ms FROM catalog_records WHERE provider=?1 AND model=?2), 0), ?4)
                 ON CONFLICT(provider, model) DO UPDATE SET
                     resolved_at_ms=excluded.resolved_at_ms, answer_json=excluded.answer_json
                 WHERE excluded.resolved_at_ms >= catalog_records.resolved_at_ms",
                params!["provider", model, 20, "\"Tombstone\""],
            )
            .unwrap();
    }
    store.migrate(migrations()).unwrap();
    for (model, id) in [("model", Some("first")), ("new", None)] {
        let saved = record(&store, "provider", model).unwrap().unwrap();
        assert_eq!((saved.trust_id.as_deref(), saved.resolved_at_ms), (id, 20));
    }
}

#[test]
fn the_last_seen_trust_survives_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    assert_eq!(trust_seen(&open(&path)).unwrap(), None);
    for (seen, _) in TrustSeen::ALL {
        set_trust_seen(&open(&path), seen).unwrap();
        assert_eq!(trust_seen(&open(&path)).unwrap(), Some(seen));
    }
}
