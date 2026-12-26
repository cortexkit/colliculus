use super::{fake::RecordingCatalog, *};
use colliculus_engines::rows::compiled_rows;
use std::collections::VecDeque;

const SEED: &str = include_str!("../../../colliculus-engines/src/rows/seed-fixture.json");

type WireReply = Result<Vec<u8>, PeerError>;

#[derive(Default)]
struct WireTransport {
    replies: Mutex<VecDeque<WireReply>>,
    calls: Mutex<Vec<(String, Value)>>,
}

impl WireTransport {
    fn answer(&self, body: Value) {
        self.replies
            .lock()
            .unwrap()
            .push_back(Ok(serde_json::to_vec(&body).unwrap()));
    }

    fn error(&self, body: Value) {
        self.replies
            .lock()
            .unwrap()
            .push_back(Err(PeerError::Refused(body)));
    }
}

#[async_trait]
impl PeerTransport for WireTransport {
    async fn call(&self, method: &str, params: Value) -> WireReply {
        self.calls.lock().unwrap().push((method.into(), params));
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Err(PeerError::Unavailable))
    }
}

fn priced() -> Value {
    json!({"state":"priced", "units":123, "exponent":9,
        "currency":"USD", "unit_provenance":{"kind":"stated"}})
}

fn wire_answer(row: &EngineRow, timestamp: i64, state: Value) -> Value {
    let mut facts = serde_json::Map::new();
    facts.insert(
        "wire.api".into(),
        json!({"value":"https://catalog.example/v1","from":"provider"}),
    );
    for key in &row.rate_keys {
        facts.insert(key.clone(), state.clone());
    }
    json!({"source":"models.dev", "catalog_version":9999,
        "resolved_at_ms":timestamp,
        "models":{format!("{}/{}", row.engine.provider, row.engine.model): facts}})
}

#[tokio::test]
async fn protocol_client_reads_seed_wire_api_and_every_named_rate_key() {
    let fixture: Value = serde_json::from_str(SEED).unwrap();
    let rows = compiled_rows().unwrap();
    for seed in fixture["engines"].as_array().unwrap() {
        let row = rows
            .iter()
            .find(|row| {
                Some(row.engine.provider.as_str()) == seed["provider"].as_str()
                    && Some(row.engine.model.as_str()) == seed["model"].as_str()
            })
            .expect("seed transcription row must be compiled");
        let transport = Arc::new(WireTransport::default());
        let mut body = wire_answer(row, 123, priced());
        let identity = format!("{}/{}", row.engine.provider, row.engine.model);
        body["models"][&identity]["wire.api"]["value"] = seed["wire_api"].clone();
        for key in row.rate_keys.iter().filter(|key| key.contains(".per_")) {
            body["models"][&identity][key]["per"] = json!(60);
        }
        body["models"][&identity]["rate.unused"] = json!({"state":"not_a_rate"});
        body["models"][&identity][format!("{}.above_context.200000", row.rate_keys[0])] =
            json!({"state":"unpriced"});
        body["models"]["other-provider/same-model"] =
            json!({"wire.api":{"value":"https://wrong.example"}});
        transport.answer(body);
        let client = CatalogClient::new(transport.clone());
        let answer = client
            .get(&row.engine.provider, &row.engine.model, &row.rate_keys)
            .await
            .unwrap();
        assert_eq!(answer.resolved_at_ms, Some(123));
        let CatalogValue::Entry(entry) = answer.value else {
            panic!("expected entry")
        };
        assert_eq!(entry.wire_api.as_deref(), seed["wire_api"].as_str());
        assert_eq!(
            entry.price_states,
            row.rate_keys
                .iter()
                .map(|key| (key.clone(), "priced".into()))
                .collect()
        );
        for key in &row.rate_keys {
            let rate = &entry.pricing.usd[key];
            assert_eq!(rate.units, 123);
            assert_eq!(rate.exponent, 9);
            assert_eq!(rate.per, if key.contains(".per_") { 60 } else { 1_000_000 });
        }
        assert_eq!(
            *transport.calls.lock().unwrap(),
            vec![(
                "catalog.get".into(),
                json!({"provider_id":row.engine.provider,"model_id":row.engine.model,
                     "fact_prefixes":["wire.api","rate.","quality.decommissioned",
                         "limit.output_video_tokens_per_second.resolution."]})
            )]
        );
        let request: fusiform_protocol::CatalogGetRequest =
            serde_json::from_value(transport.calls.lock().unwrap()[0].1.clone()).unwrap();
        assert_eq!(
            request.provider_id.as_deref(),
            Some(row.engine.provider.as_str())
        );
        assert_eq!(request.model_id.as_deref(), Some(row.engine.model.as_str()));
    }
}

#[tokio::test]
async fn pinned_retired_and_unknown_replies_decode_as_tombstones() {
    let fixture: Value = serde_json::from_str(SEED).unwrap();
    let transport = Arc::new(WireTransport::default());
    transport.answer(fixture["retired"].clone());
    let sdk_error: subc_protocol::ErrorBody =
        serde_json::from_value(fixture["unknown"].clone()).unwrap();
    assert_eq!(sdk_error.detail, None);
    transport.error(serde_json::to_value(sdk_error).unwrap());
    let client = CatalogClient::new(transport);
    assert_eq!(
        client.get("poe", "google/veo-3", &[]).await.unwrap(),
        retired(None)
    );
    // The service turns this into a tombstone of the current trust period.
    assert_eq!(
        client.get("openai", "unknown-model", &[]).await,
        Err(CatalogError::NoCoverage(None))
    );
}

#[test]
fn fusiforms_served_decommission_mark_decodes() {
    // A real served reply: `quality.decommissioned` comes bare, not as
    // `{value, from}` like `wire.api`, and must still mark the row.
    let bytes = include_bytes!("../../test-vectors/fusiform-catalog-v1/one-model-current.json");
    let CatalogValue::Entry(entry) = super::decode(bytes, "anthropic", "claude-sonnet-4-5", &[])
        .unwrap()
        .value
    else {
        panic!("expected entry")
    };
    assert!(entry.decommissioned);
}

#[test]
fn fusiforms_served_media_rows_price_every_key_their_compiled_rows_need() {
    // Replies Fusiform recorded from its real handler for the direct media
    // engines. A compiled row is offered only when every rate key it lists is
    // priced and the catalog serves its base address, so a key spelled one way
    // in the row and another in the catalog leaves the engine unavailable.
    let rows = colliculus_engines::rows::compiled_rows().unwrap();
    for (file, bytes) in [
        (
            "deepgram--nova-3.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/deepgram--nova-3.json")[..],
        ),
        (
            "assemblyai--assemblyai-stt-3-7.json",
            &include_bytes!(
                "../../test-vectors/fusiform-media-batch2/assemblyai--assemblyai-stt-3-7.json"
            )[..],
        ),
        (
            "speechmatics--enhanced.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/speechmatics--enhanced.json")
                [..],
        ),
        (
            "revai--machine.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/revai--machine.json")[..],
        ),
        (
            "rime--coda.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/rime--coda.json")[..],
        ),
        (
            "murf--falcon-2.1.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/murf--falcon-2.1.json")[..],
        ),
        (
            "fish-audio--s3-pro.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/fish-audio--s3-pro.json")[..],
        ),
        (
            "inworld--inworld-tts-2.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/inworld--inworld-tts-2.json")
                [..],
        ),
        (
            "bfl--flux-3.1-image.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/bfl--flux-3.1-image.json")[..],
        ),
        (
            "recraft--recraftv4_1.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/recraft--recraftv4_1.json")[..],
        ),
        (
            "ideogram--ideogram-4-6.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/ideogram--ideogram-4-6.json")
                [..],
        ),
        (
            "bria--fibo-2.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/bria--fibo-2.json")[..],
        ),
        (
            "runway--gen4.5.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/runway--gen4.5.json")[..],
        ),
        (
            "ltx--ltx-2-5-pro.json",
            &include_bytes!("../../test-vectors/fusiform-media-batch2/ltx--ltx-2-5-pro.json")[..],
        ),
    ] {
        let (provider, model) = file.trim_end_matches(".json").split_once("--").unwrap();
        let row = rows
            .iter()
            .find(|row| row.engine.provider == provider && row.engine.model == model)
            .unwrap_or_else(|| panic!("{file}: no compiled row"));
        let CatalogValue::Entry(entry) = super::decode(bytes, provider, model, &row.rate_keys)
            .unwrap()
            .value
        else {
            panic!("{file}: expected entry")
        };
        for key in &row.rate_keys {
            assert!(entry.is_priced(key), "{file}: {key} not priced");
        }
        assert!(
            entry
                .wire_api
                .as_deref()
                .is_some_and(|url| url.starts_with("https://")),
            "{file}: no base address"
        );
    }
}

#[test]
fn an_address_without_encryption_is_not_taken_over() {
    let rows = compiled_rows().unwrap();
    let row = &rows[0];
    for (address, expected) in [
        (
            "https://api.openai.com/v1",
            Some("https://api.openai.com/v1"),
        ),
        ("http://api.openai.com/v1", None),
        ("ftp://api.openai.com/v1", None),
    ] {
        let mut body = wire_answer(row, 123, priced());
        let identity = format!("{}/{}", row.engine.provider, row.engine.model);
        body["models"][&identity]["wire.api"]["value"] = json!(address);
        let bytes = serde_json::to_vec(&body).unwrap();
        let answer = super::decode(
            &bytes,
            &row.engine.provider,
            &row.engine.model,
            &row.rate_keys,
        );
        let CatalogValue::Entry(entry) = answer.unwrap().value else {
            panic!("expected an entry");
        };
        assert_eq!(entry.wire_api.as_deref(), expected);
    }
}

/// With the running catalog's own replies, not with invented prices: a call model
/// isn't offered when one of its rates counts as unpriced.
#[test]
fn every_call_model_is_priced_by_the_running_catalog() {
    let rows = colliculus_engines::rows::compiled_rows().unwrap();
    let replies = [
        (
            "google/gemini-live-1",
            &include_bytes!(
                "../../test-vectors/fusiform-call-models-v1/google--gemini-live-1.json"
            )[..],
        ),
        (
            "google/gemini-live-duplex-1",
            &include_bytes!(
                "../../test-vectors/fusiform-call-models-v1/google--gemini-live-duplex-1.json"
            )[..],
        ),
        (
            "openai/gpt-live-1.2",
            &include_bytes!("../../test-vectors/fusiform-call-models-v1/openai--gpt-live-1.2.json")
                [..],
        ),
    ];
    for row in rows.iter().filter(|row| row.engine.kind == Kind::Realtime) {
        let (provider, model) = (&row.engine.provider, &row.engine.model);
        let name = format!("{provider}/{model}");
        let (_, reply) = replies
            .iter()
            .find(|(replied, _)| *replied == name)
            .unwrap_or_else(|| panic!("{name}: no recorded reply"));
        let CatalogValue::Entry(entry) = super::decode(reply, provider, model, &row.rate_keys)
            .unwrap()
            .value
        else {
            panic!("{name}: expected entry")
        };
        for key in &row.rate_keys {
            assert!(entry.is_priced(key), "{name}: {key} not priced");
        }
        let minute = match model.as_str() {
            "gemini-live-1" => crate::budget::live_minute(&entry),
            "gemini-live-duplex-1" => crate::budget::duplex_minute(&entry),
            _ => crate::budget::gpt_live_minute(&entry),
        };
        assert!(minute.is_some_and(|nanos| nanos > 0), "{name}: {minute:?}");
    }
}

#[tokio::test]
async fn decommissioned_fact_survives_restart_and_omission_restores_live_entry() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let transport = Arc::new(WireTransport::default());
    let mut body = wire_answer(&row(), 20, priced());
    body["models"]["openai/gpt-transcribe"]["quality.decommissioned"] = json!(true);
    transport.answer(body);
    let catalog = service(&path, Arc::new(CatalogClient::new(transport.clone())));
    catalog.refresh(&row()).await.unwrap();
    drop(catalog);
    let catalog = service(&path, Arc::new(CatalogClient::new(transport.clone())));
    let CatalogValue::Entry(entry) = cached(&catalog).value else {
        panic!("expected entry")
    };
    assert!(entry.decommissioned);
    transport.answer(wire_answer(&row(), 30, priced()));
    catalog.refresh(&row()).await.unwrap();
    let CatalogValue::Entry(entry) = cached(&catalog).value else {
        panic!("expected entry")
    };
    assert!(!entry.decommissioned);
}

#[tokio::test]
async fn wire_timestamp_not_catalog_version_orders_authoritative_answers() {
    for state in [
        json!({"state":"unpriced", "reason":"missing_rate"}),
        Value::Null,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("catalog.sqlite");
        let transport = Arc::new(WireTransport::default());
        transport.answer(wire_answer(&row(), 10, priced()));
        let negative = if state.is_null() {
            json!({"source":"models.dev", "catalog_version":1,"resolved_at_ms":20,"models":{},
                "retired":[{"model":"openai/gpt-transcribe", "retired_at_ms":99999}]})
        } else {
            let mut body = wire_answer(&row(), 20, state);
            body["catalog_version"] = json!(1);
            body
        };
        transport.answer(negative);
        let catalog = service(&path, Arc::new(CatalogClient::new(transport.clone())));
        catalog.refresh(&row()).await.unwrap();
        catalog.refresh(&row()).await.unwrap();
        let negative = cached(&catalog);
        assert_eq!(negative.resolved_at_ms, 20);
        transport.answer(wire_answer(&row(), 10, priced()));
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog), negative);
        drop(catalog);
        let catalog = service(&path, Arc::new(CatalogClient::new(transport.clone())));
        assert_eq!(
            catalog.refresh(&row()).await,
            Err(CatalogError::Unavailable)
        );
        assert_eq!(cached(&catalog), negative);
        transport.answer(wire_answer(&row(), 30, priced()));
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog).resolved_at_ms, 30);
        assert_eq!(cached(&catalog).value, answer(None, "priced").value);
    }
}

#[tokio::test]
async fn omitted_timestamps_inherit_and_missing_facts_are_authoritative_entries() {
    let directory = tempfile::tempdir().unwrap();
    let transport = Arc::new(WireTransport::default());
    let catalog = service(
        &directory.path().join("catalog.sqlite"),
        Arc::new(CatalogClient::new(transport.clone())),
    );
    transport.answer(wire_answer(&row(), 30, priced()));
    catalog.refresh(&row()).await.unwrap();
    let body = json!({"source":"models.dev","catalog_version":50000,
        "models":{"openai/gpt-transcribe":{}}});
    transport.answer(body);
    catalog.refresh(&row()).await.unwrap();
    assert_eq!(
        cached(&catalog),
        CatalogRecord {
            trust_id: None,
            resolved_at_ms: 30,
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: None,
                price_states: BTreeMap::new()
            })
        }
    );
    transport.error(json!({"code":"no_coverage","message":"unknown provider \"openai\": fusiform has never recorded a model under that id"}));
    catalog.refresh(&row()).await.unwrap();
    assert_eq!(
        cached(&catalog),
        CatalogRecord {
            trust_id: None,
            resolved_at_ms: 30,
            value: CatalogValue::Tombstone
        }
    );
}

#[tokio::test]
async fn stated_zero_is_priced_but_absent_rates_and_references_to_them_are_not() {
    for (state, expected) in [
        (json!({"state":"stated_zero"}), "stated_zero"),
        (json!({"state":"billed_as","key":"rate.input"}), "billed_as"),
    ] {
        let transport = Arc::new(WireTransport::default());
        transport.answer(wire_answer(&row(), 1, state));
        let answer = CatalogClient::new(transport)
            .get(
                &row().engine.provider,
                &row().engine.model,
                &row().rate_keys,
            )
            .await
            .unwrap();
        let CatalogValue::Entry(entry) = answer.value else {
            panic!("expected entry")
        };
        assert_eq!(entry.price_states[&row().rate_keys[0]], expected);
        assert_eq!(
            entry.is_priced(&row().rate_keys[0]),
            expected == "stated_zero"
        );
        assert!(!entry.is_priced("rate.absent"));
    }
}

#[tokio::test]
async fn other_refusals_and_undecodable_wire_replies_keep_record() {
    let directory = tempfile::tempdir().unwrap();
    let transport = Arc::new(WireTransport::default());
    let catalog = service(
        &directory.path().join("catalog.sqlite"),
        Arc::new(CatalogClient::new(transport.clone())),
    );
    transport.answer(wire_answer(&row(), 30, priced()));
    catalog.refresh(&row()).await.unwrap();
    let original = cached(&catalog);
    for error in [
        json!({"code":"unavailable","reason":"warming"}),
        json!({"code":"internal"}),
        json!({"code":"missing_grant"}),
        json!({"code":"bad_request"}),
        json!({"code":"catalog_changed"}),
    ] {
        transport.error(error);
        assert_eq!(catalog.refresh(&row()).await, Err(CatalogError::Refused));
        assert_eq!(cached(&catalog), original);
    }
    let mut bad_timestamp = wire_answer(&row(), 50, priced());
    bad_timestamp["resolved_at_ms"] = json!("50");
    let mut bad_wire = wire_answer(&row(), 50, priced());
    bad_wire["models"]["openai/gpt-transcribe"]["wire.api"] = json!("https://wrong-shape.example");
    let mut paged = wire_answer(&row(), 50, priced());
    paged["next_page_token"] = json!("not-an-unpaged-answer");
    for body in [
        json!({}),
        bad_timestamp,
        bad_wire,
        paged,
        wire_answer(&row(), 50, json!({"state":"priced"})),
        wire_answer(&row(), 50, json!({"state":"unknown"})),
        json!({"source":"models.dev","resolved_at_ms":50,"catalog_version":1,"models":{}}),
    ] {
        transport.answer(body);
        assert_eq!(
            catalog.refresh(&row()).await,
            Err(CatalogError::InvalidReply)
        );
        assert_eq!(cached(&catalog), original);
    }
    transport
        .replies
        .lock()
        .unwrap()
        .push_back(Ok(b"not JSON".to_vec()));
    assert_eq!(
        catalog.refresh(&row()).await,
        Err(CatalogError::InvalidReply)
    );
    assert_eq!(cached(&catalog), original);
}

struct HangingTransport;

#[async_trait]
impl PeerTransport for HangingTransport {
    async fn call(&self, _method: &str, _params: Value) -> WireReply {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_protocol_client_bounds_transport_to_ten_seconds() {
    let start = tokio::time::Instant::now();
    let client = CatalogClient::new(Arc::new(HangingTransport));
    assert_eq!(
        client.get("provider", "model", &[]).await,
        Err(CatalogError::Timeout)
    );
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

fn row() -> EngineRow {
    compiled_rows().unwrap().remove(0)
}

fn answer(timestamp: Option<i64>, state: &str) -> CatalogAnswer {
    CatalogAnswer {
        trust_id: None,
        resolved_at_ms: timestamp,
        value: CatalogValue::Entry(CatalogEntry {
            pricing: Default::default(),
            decommissioned: false,
            wire_api: Some("https://catalog.example/v1".into()),
            price_states: BTreeMap::from([(row().rate_keys[0].clone(), state.into())]),
        }),
    }
}

fn retired(timestamp: Option<i64>) -> CatalogAnswer {
    CatalogAnswer {
        trust_id: None,
        resolved_at_ms: timestamp,
        value: CatalogValue::Tombstone,
    }
}

/// Reads of an older Model Catalog, whose answers carry no trust id.
fn service(path: &std::path::Path, source: Arc<dyn CatalogSource>) -> CatalogService {
    let mut store = Store::open(path).unwrap();
    crate::service::migrate(&mut store).unwrap();
    CatalogService::new(
        Arc::new(Mutex::new(store)),
        source,
        crate::catalog::fake::ScriptedTrust::not_served(),
    )
}

fn cached(service: &CatalogService) -> CatalogRecord {
    service
        .record(&row().engine.provider, &row().engine.model)
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn external_trigger_notifies_subscriber_after_persistence() {
    let directory = tempfile::tempdir().unwrap();
    let source = Arc::new(RecordingCatalog::default());
    source.push(Ok(answer(Some(10), "priced")));
    let catalog = service(&directory.path().join("catalog.sqlite"), source);
    let mut changed = catalog.subscribe();
    catalog.trigger(&row()).wait().await.unwrap();
    assert!(changed.has_changed().unwrap());
    changed.changed().await.unwrap();
    assert_eq!(*changed.borrow_and_update(), 1);
    assert_eq!(cached(&catalog).resolved_at_ms, 10);
}

#[tokio::test]
async fn authoritative_unpriced_and_retired_answers_survive_unreachable_restart() {
    for negative in [answer(Some(20), "unpriced"), retired(Some(20))] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("catalog.sqlite");
        let source = Arc::new(RecordingCatalog::default());
        source.push(Ok(answer(Some(10), "priced")));
        source.push(Ok(negative.clone()));
        let catalog = service(&path, source);
        catalog.refresh(&row()).await.unwrap();
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog).value, negative.value);
        drop(catalog);

        let catalog = service(&path, Arc::new(RecordingCatalog::default()));
        assert_eq!(
            catalog.refresh(&row()).await,
            Err(CatalogError::Unavailable)
        );
        assert_eq!(cached(&catalog).value, negative.value);
        assert_eq!(cached(&catalog).resolved_at_ms, 20);
    }
}

#[tokio::test]
async fn older_price_cannot_undo_negative_before_or_after_restart() {
    for negative in [answer(Some(20), "unpriced"), retired(Some(20))] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("catalog.sqlite");
        let source = Arc::new(RecordingCatalog::default());
        source.push(Ok(negative.clone()));
        source.push(Ok(answer(Some(10), "priced")));
        let catalog = service(&path, source);
        catalog.refresh(&row()).await.unwrap();
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog).value, negative.value);
        drop(catalog);

        let source = Arc::new(RecordingCatalog::default());
        source.push(Ok(answer(Some(10), "priced")));
        source.push(Ok(answer(Some(30), "priced")));
        let catalog = service(&path, source);
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog).value, negative.value);
        catalog.refresh(&row()).await.unwrap();
        assert_eq!(cached(&catalog).value, answer(None, "priced").value);
        assert_eq!(cached(&catalog).resolved_at_ms, 30);
    }
}

#[tokio::test]
async fn first_untimestamped_retirement_survives_restart_and_later_price_restores() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("catalog.sqlite");
    let source = Arc::new(RecordingCatalog::default());
    source.push(Ok(retired(None)));
    let catalog = service(&path, source);
    catalog.refresh(&row()).await.unwrap();
    assert_eq!(cached(&catalog).resolved_at_ms, 0);
    drop(catalog);

    let source = Arc::new(RecordingCatalog::default());
    source.push(Err(CatalogError::Unavailable));
    source.push(Ok(answer(Some(10), "priced")));
    let catalog = service(&path, source);
    assert_eq!(
        catalog.refresh(&row()).await,
        Err(CatalogError::Unavailable)
    );
    assert_eq!(cached(&catalog).value, CatalogValue::Tombstone);
    assert_eq!(cached(&catalog).resolved_at_ms, 0);
    catalog.refresh(&row()).await.unwrap();
    assert_eq!(cached(&catalog).value, answer(None, "priced").value);
    assert_eq!(cached(&catalog).resolved_at_ms, 10);
}

#[tokio::test]
async fn nonanswers_leave_existing_record_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let source = Arc::new(RecordingCatalog::default());
    source.push(Ok(answer(Some(30), "priced")));
    let catalog = service(&directory.path().join("catalog.sqlite"), source.clone());
    catalog.refresh(&row()).await.unwrap();
    let original = cached(&catalog);
    for error in [
        CatalogError::Refused,
        CatalogError::Unavailable,
        CatalogError::InvalidReply,
    ] {
        source.push(Err(error));
        assert_eq!(catalog.refresh(&row()).await, Err(error));
        assert_eq!(cached(&catalog), original);
    }
}

#[tokio::test(start_paused = true)]
async fn read_times_out_at_ten_seconds_without_losing_record() {
    let directory = tempfile::tempdir().unwrap();
    let source = Arc::new(RecordingCatalog::default());
    source.push(Ok(retired(Some(20))));
    let catalog = service(&directory.path().join("catalog.sqlite"), source.clone());
    catalog.refresh(&row()).await.unwrap();
    let original = cached(&catalog);
    let _release = source.push_blocked(Ok(answer(Some(30), "priced")));
    let ticket = catalog.trigger(&row());
    source.wait_for_calls(2).await;
    tokio::time::advance(Duration::from_millis(9_999)).await;
    assert!(ticket.completed.borrow().generation < ticket.generation);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(ticket.wait().await, Err(CatalogError::Timeout));
    assert_eq!(cached(&catalog), original);
}

#[tokio::test]
async fn in_flight_triggers_coalesce_and_apply_before_next_read() {
    let directory = tempfile::tempdir().unwrap();
    let source = Arc::new(RecordingCatalog::default());
    let first = source.push_blocked(Ok(retired(Some(20))));
    let second = source.push_blocked(Ok(answer(Some(10), "priced")));
    let catalog = service(&directory.path().join("catalog.sqlite"), source.clone());
    let first_ticket = catalog.trigger(&row());
    source.wait_for_calls(1).await;
    let tickets: Vec<_> = (0..8).map(|_| catalog.trigger(&row())).collect();
    assert_eq!(source.calls().len(), 1);
    first.add_permits(1);
    source.wait_for_calls(2).await;
    first_ticket.wait().await.unwrap();
    // The second source call has started, so this checks persistence ordering,
    // not merely the eventual outcome after both replies have been applied.
    assert_eq!(cached(&catalog).value, CatalogValue::Tombstone);
    assert_eq!(cached(&catalog).resolved_at_ms, 20);
    second.add_permits(1);
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    assert_eq!(source.calls().len(), 2);
    assert_eq!(cached(&catalog).value, CatalogValue::Tombstone);
    assert_eq!(cached(&catalog).resolved_at_ms, 20);
}

#[tokio::test]
async fn independent_engine_reads_do_not_block_each_other_and_cancelled_waiters_do_not_strand_reads(
) {
    let directory = tempfile::tempdir().unwrap();
    let source = Arc::new(RecordingCatalog::default());
    let first = source.push_blocked(Ok(retired(Some(20))));
    let second = source.push_blocked(Ok(retired(Some(30))));
    let catalog = service(&directory.path().join("catalog.sqlite"), source.clone());
    drop(catalog.trigger(&row()));
    source.wait_for_calls(1).await;
    let mut other = row();
    other.engine.provider = "another-provider".into();
    let ticket = catalog.trigger(&other);
    source.wait_for_calls(2).await;
    second.add_permits(1);
    ticket.wait().await.unwrap();
    assert_eq!(
        catalog
            .record(&other.engine.provider, &other.engine.model)
            .unwrap()
            .unwrap()
            .resolved_at_ms,
        30
    );
    let pending = catalog.trigger(&row());
    first.add_permits(1);
    assert_eq!(pending.wait().await, Err(CatalogError::Unavailable));
    assert_eq!(cached(&catalog).resolved_at_ms, 20);
}
