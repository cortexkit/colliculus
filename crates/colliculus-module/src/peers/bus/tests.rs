use super::wakes::Wake;
use super::*;
use crate::peers::fake::bus::RecordingBus;
use colliculus_core::{
    context::HeadSession,
    store::Store,
    usage::{Usage, UsageService},
};
use cortexkit_role_media::usage::*;
use std::sync::atomic::Ordering;

fn usage(path: &std::path::Path) -> Arc<Usage> {
    let mut store = Store::open(path).unwrap();
    store.migrate(colliculus_core::usage::migrations()).unwrap();
    Arc::new(Usage::new(
        Arc::new(Mutex::new(store)),
        "invented-reader".into(),
    ))
}

fn record(id: &str) -> UsageRecord {
    UsageRecord::new(
        id.into(),
        "invented-principal".into(),
        "fixture".into(),
        "model".into(),
        ChargeBasis::Local,
        UsageStatus::Done,
    )
    .with_stream_id(format!("stream-{id}"))
}

#[tokio::test]
async fn usage_cursor_orders_retries_acknowledgements_and_restart_independently_of_usage_ack() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.sqlite");
    let feed = usage(&path);
    let bus = Arc::new(RecordingBus::default());
    let session = BusSession::default();
    session.install(bus.clone());
    let records = [
        record("first").with_caller(UsageCaller::new(Some("invented-agent".into()), None)),
        record("second"),
        record("third"),
    ];
    for r in &records {
        feed.finalize(r.clone()).await.unwrap();
    }
    // The polling reader can acknowledge before the bus; neither cursor owns the other.
    feed.ack("invented-reader", UsageAckRequest::new(2))
        .await
        .unwrap();
    bus.results
        .lock()
        .unwrap()
        .extend([Err("fake_publish_failed"), Ok(false), Ok(true)]);
    assert_eq!(
        session.publish_usage_once(feed.as_ref()).await,
        Err("fake_publish_failed")
    );
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 1);
    assert_eq!(session.publish_usage_once(feed.as_ref()).await, Ok(true));
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 2);
    assert_eq!(session.publish_usage_once(feed.as_ref()).await, Ok(true));
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 3);
    drop(feed);
    let feed = usage(&path);
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 3);
    assert_eq!(session.publish_usage_once(feed.as_ref()).await, Ok(true));
    assert!(feed.bus_next().await.unwrap().is_none());
    let attempts = bus.attempts.lock().unwrap().clone();
    assert_eq!(
        attempts.iter().map(|p| p.id.as_str()).collect::<Vec<_>>(),
        ["first", "first", "second", "third"]
    );
    for (attempt, expected) in
        attempts
            .iter()
            .zip([&records[0], &records[0], &records[1], &records[2]])
    {
        assert_eq!(attempt.event, "usage_recorded");
        assert_eq!(
            serde_json::from_slice::<UsageRecord>(&attempt.body).unwrap(),
            *expected
        );
    }
    let page = feed
        .read("invented-reader", UsageReadRequest::new(100))
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].record.as_ref(), Some(&records[2]));
    assert_eq!(
        feed.ack("invented-reader", UsageAckRequest::new(0))
            .await
            .unwrap()
            .acked_through_seq,
        2
    );
}

#[tokio::test]
async fn typical_usage_with_attribution_near_bounds_still_publishes_inline() {
    let dir = tempfile::tempdir().unwrap();
    let feed = usage(&dir.path().join("usage.sqlite"));
    let bus = Arc::new(RecordingBus::default());
    let session = BusSession::default();
    session.install(bus.clone());

    let record = UsageRecord::new(
        colliculus_core::realtime::call_record_id(
            "reserved:callosum",
            "example-phone-call",
            "openai",
            "gpt-live-transcribe",
        ),
        "reserved:callosum".into(),
        "openai".into(),
        "gpt-live-transcribe".into(),
        ChargeBasis::Vendor,
        UsageStatus::Ended,
    )
    .with_call_id("example-phone-call".into())
    .with_decision_id("example-routing-decision".into())
    .with_credential_ref("invented-credential".into())
    .with_auth_method(AuthMethod::ApiKey)
    .with_times(1_800_000_000_000, 1_800_000_003_125)
    .with_measurements(vec![Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        "3.125".into(),
        Measure::Billed,
        Source::VendorReply,
    )]);
    let before = serde_json::to_vec(&record).unwrap().len();
    let typical = record.clone().with_caller(UsageCaller::new(
        Some("example-agent".into()),
        Some(UsageDevice::new(
            "phone".into(),
            "a".repeat(32),
            "example-pairing".into(),
            "Example Phone".into(),
        )),
    ));
    let after = serde_json::to_vec(&typical).unwrap().len();
    // Escaping expands a stated agent id and pairing id, and a roster name can be multibyte.
    let bounded = record.with_caller(UsageCaller::new(
        Some("\u{001f}".repeat(256)),
        Some(UsageDevice::new(
            "phone".into(),
            "a".repeat(32),
            "\\".repeat(256),
            "🦀".repeat(80),
        )),
    ));
    feed.finalize(bounded.clone()).await.unwrap();
    assert_eq!(session.publish_usage_once(feed.as_ref()).await, Ok(true));
    let attempts = bus.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 1);
    let body = &attempts[0].body;
    assert!(before < after && after < body.len() && body.len() <= 4096);
    assert_eq!(
        serde_json::from_slice::<UsageRecord>(body).unwrap(),
        bounded
    );
    println!("Typical usage body: {before} bytes without caller, {after} with caller, {} at caller bounds", body.len());
}

#[tokio::test]
async fn excluded_usage_is_counted_and_cursor_does_not_block_later_facts() {
    let dir = tempfile::tempdir().unwrap();
    let feed = usage(&dir.path().join("usage.sqlite"));
    let mut large = record("large");
    large.selectors = (0..16).map(|n| (n.to_string(), "x".repeat(256))).collect();
    feed.finalize(large.clone()).await.unwrap();
    feed.seed_usage_entry(vec![0xff]).await.unwrap();
    feed.finalize(record("after")).await.unwrap();
    let session = BusSession::default();
    let bus = Arc::new(RecordingBus::default());
    session.install(bus.clone());
    for _ in 0..3 {
        assert_eq!(session.publish_usage_once(feed.as_ref()).await, Ok(true));
    }
    assert_eq!(session.health.lock().unwrap().excluded_oversize, 1);
    assert_eq!(session.health.lock().unwrap().excluded_raw, 1);
    assert_eq!(
        bus.attempts
            .lock()
            .unwrap()
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        ["after"]
    );
    let page = feed
        .read("invented-reader", UsageReadRequest::new(100))
        .await
        .unwrap();
    assert_eq!(page.entries[0].record.as_ref(), Some(&large));
    assert!(page.entries[1].raw.is_some());
}

#[tokio::test]
async fn usage_commit_wakes_publisher_without_waiting_for_backstop() {
    let dir = tempfile::tempdir().unwrap();
    let feed = usage(&dir.path().join("usage.sqlite"));
    let wake = feed.bus_wake().unwrap();
    feed.finalize(record("committed")).await.unwrap();
    tokio::time::timeout(Duration::from_millis(100), wake.notified())
        .await
        .unwrap();
    assert_eq!(
        feed.bus_next()
            .await
            .unwrap()
            .unwrap()
            .record
            .unwrap()
            .record_id,
        "committed"
    );
}

fn captured(text: &str) -> Event {
    let value: serde_json::Value = serde_json::from_str(text).unwrap();
    let names = cortexkit_bus_naming::AccountNames::derive("box_sample").unwrap();
    let subject = names
        .parse_event_subject(value["subject"].as_str().unwrap())
        .unwrap();
    Event {
        module: subject.module,
        event: subject.event,
        version: subject.version,
        body: value["body"].as_str().unwrap().as_bytes().to_vec(),
        headers: serde_json::from_value(value["headers"].clone()).unwrap(),
    }
}

#[test]
fn real_broca_header_matches_head_identity_and_never_body_session_ref() {
    let mut event = captured(include_str!("fixtures/broca-run-ended.json"));
    let head = HeadSession {
        runner_module: "broca".into(),
        harness: "store-actor".into(),
        session: "s1".into(),
        residence_epoch: 1,
    };
    assert!(Wake::decode(&event).unwrap().matches("agent-a", &head));
    event
        .headers
        .insert("session_ref".into(), "not-the-head".into());
    assert!(!Wake::decode(&event).unwrap().matches("agent-a", &head));
    event.headers.remove("session_ref");
    assert_eq!(Wake::decode(&event), Err("session_ref"));
}

#[test]
fn board_wakes_accept_both_prefrontal_names_and_no_other_publisher() {
    let mut event = Event {
        module: String::new(),
        event: "board_changed".into(),
        version: 1,
        body: br#"{"agent_id":"agent-a","seq":9}"#.to_vec(),
        headers: Default::default(),
    };
    for module in ["prefrontal-core", "prefrontal"] {
        event.module = module.into();
        assert_eq!(
            Wake::decode(&event),
            Ok(Wake::Board {
                agent: "agent-a".into(),
                seq: 9,
            })
        );
        event.body = br#"{"agent_id":"agent-a"}"#.to_vec();
        assert_eq!(Wake::decode(&event), Err("board_seq"));
        event.body = br#"{"agent_id":"agent-a","seq":9}"#.to_vec();
    }
    event.module = "another-module".into();
    assert_eq!(Wake::decode(&event), Err("unknown_subject"));
}

#[test]
fn real_memory_capture_is_a_conservative_wake_and_synthetic_shapes_are_validated() {
    let mut event = captured(include_str!("fixtures/memory-changed.json"));
    assert_eq!(Wake::decode(&event), Ok(Wake::Memory));
    event.headers.insert("level".into(), "global".into());
    event.headers.remove("owner_id");
    assert_eq!(Wake::decode(&event), Ok(Wake::Memory));
    event.headers.insert("level".into(), "workspace".into());
    assert_eq!(Wake::decode(&event), Err("memory_owner"));
    event.module = "prefrontal-core".into();
    event.event = "board_changed".into();
    event.body = br#"{"agent_id":"agent-a","seq":9}"#.to_vec();
    let wake = Wake::decode(&event).unwrap();
    let head = HeadSession {
        runner_module: "broca".into(),
        harness: "store-actor".into(),
        session: "s1".into(),
        residence_epoch: 1,
    };
    assert!(wake.matches("agent-a", &head));
    assert!(!wake.matches("agent-b", &head));
    event.module = "thalamus-harness".into();
    event.event = "turn_ended".into();
    event.headers.insert(
        "session_ref".into(),
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner: "broca",
            harness: "store-actor",
            session: "s1",
        }),
    );
    event.body = br#"{"session_ref":"wrong"}"#.to_vec();
    assert!(Wake::decode(&event).unwrap().matches("agent-a", &head));
    event.version = 2;
    assert_eq!(Wake::decode(&event), Err("unknown_version"));
}

#[tokio::test]
async fn missing_bus_does_not_consume_usage() {
    let dir = tempfile::tempdir().unwrap();
    let feed = usage(&dir.path().join("usage.sqlite"));
    feed.finalize(record("pending")).await.unwrap();
    let session = BusSession::default();
    assert_eq!(
        session.publish_usage_once(feed.as_ref()).await,
        Err("bus_unavailable")
    );
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 1);
    assert_eq!(session.health.lock().unwrap().publish_failures, 1);
    let bus = Arc::new(RecordingBus::default());
    bus.failed.store(true, Ordering::Release);
    session.install(bus);
    assert_eq!(
        session.publish_usage_once(feed.as_ref()).await,
        Err("fake_bus_down")
    );
    assert_eq!(feed.bus_next().await.unwrap().unwrap().seq, 1);
}

#[test]
fn news_about_local_models_is_a_wake_and_other_events_of_that_engine_are_not() {
    let event = |name: &str| Event {
        module: "synapse".into(),
        event: name.into(),
        version: 1,
        body: b"{}".to_vec(),
        headers: Default::default(),
    };
    for name in ["models_changed", "download_state"] {
        assert_eq!(Wake::decode(&event(name)), Ok(Wake::LocalModels));
    }
    assert_eq!(
        Wake::decode(&event("findings_changed")),
        Err("unknown_subject")
    );
}

#[test]
fn a_trust_event_wakes_only_with_a_body_the_protocol_knows() {
    use wakes::Wake;
    let event = |version, body: &str| Event {
        module: "fusiform".into(),
        event: "catalog_trust".into(),
        version,
        body: body.into(),
        headers: Default::default(),
    };
    for state in ["verified", "withdrawn", "first_release_pending"] {
        let body = format!(r#"{{"state":"{state}","id":"0123456789abcdef0123456789abcdef"}}"#);
        assert_eq!(Wake::decode(&event(1, &body)), Ok(Wake::CatalogTrust));
        assert_eq!(Wake::decode(&event(2, &body)), Err("unknown_version"));
    }
    for body in ["{}", r#"{"state":"verified","id":"short"}"#] {
        assert_eq!(Wake::decode(&event(1, body)), Err("catalog_trust_payload"));
    }
}
