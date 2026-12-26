use super::{assembly_with_clock, Recording};
use crate::{
    peers::bus::BusSession,
    service::bus::{bus_client_options, watch_connection},
};
use colliculus_core::clock::Clock;
use cortexkit_bus_client::ConnectionState::{Connected, Reconnecting};
use futures_util::poll;
use std::{
    pin::pin,
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};
use subc_client_rs::{HealthStatus, ModuleHandler};
use tokio::sync::watch;

const STARTED_MS: u64 = 100_000;

struct ManualClock(AtomicU64);

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

impl ManualClock {
    fn set(&self, ms: u64) {
        self.0.store(ms, Relaxed);
    }
}

fn setup() -> (super::Handler, Arc<BusSession>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock(AtomicU64::new(STARTED_MS)));
    let bus = Arc::new(BusSession::starting_at(clock.now_ms()));
    let handler = assembly_with_clock(&Arc::new(Recording::default()), clock.clone());
    (handler.with_bus(bus.clone()), bus, clock)
}

#[test]
fn bus_client_leaves_startup_retries_to_the_service() {
    assert_eq!(bus_client_options().startup_grace, Duration::ZERO);
}

#[tokio::test]
async fn reconnecting_degrades_at_60_seconds_and_connected_clears_it() {
    let (handler, bus, clock) = setup();
    handler.recover().await.unwrap();
    let (states, state_rx) = watch::channel(Connected);
    let (_maintenance, maintenance_rx) = watch::channel(0);
    let mut monitor = pin!(watch_connection(&bus, state_rx, maintenance_rx));
    assert!(poll!(&mut monitor).is_pending());

    let outage = STARTED_MS + 10_000;
    // Watch processing can lag behind the disconnect; the client timestamps it.
    clock.set(outage + 59_000);
    states
        .send(Reconnecting {
            since_unix_ms: outage,
        })
        .unwrap();
    assert!(poll!(&mut monitor).is_pending());
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert!(!health.detail.unwrap().contains("bus_unreachable"));
    assert_eq!(health.metrics.unwrap()["bus_unreachable_age_ms"], 59_000);

    clock.set(outage + 60_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert_eq!(
        health.summary.as_deref(),
        Some("Can't reach the message bus")
    );
    let detail = health.detail.unwrap();
    assert!(detail.contains("; bus_unreachable"));
    assert!(detail.contains("; bus {"));
    assert_eq!(health.metrics.unwrap()["bus_unreachable_age_ms"], 60_000);

    states.send(Connected).unwrap();
    assert!(poll!(&mut monitor).is_pending());
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert!(health.summary.is_none());
    assert!(!health.detail.unwrap().contains("bus_unreachable"));
    assert!(health.metrics.unwrap()["bus_unreachable_age_ms"].is_null());
}

#[tokio::test]
async fn never_connected_counts_from_start_not_first_failure() {
    let (handler, bus, clock) = setup();
    handler.recover().await.unwrap();
    clock.set(STARTED_MS + 20_000);
    bus.connect_failed(clock.now_ms());

    clock.set(STARTED_MS + 59_999);
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
    clock.set(STARTED_MS + 60_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert!(health.detail.unwrap().contains("; bus_unreachable"));
    assert_eq!(health.metrics.unwrap()["bus_unreachable_age_ms"], 60_000);
}

#[tokio::test]
async fn failed_client_rebuilds_keep_the_original_outage_age() {
    let (handler, bus, clock) = setup();
    handler.recover().await.unwrap();
    let outage = STARTED_MS + 10_000;
    let (states, state_rx) = watch::channel(Connected);
    let (maintenance, maintenance_rx) = watch::channel(0);
    let mut monitor = pin!(watch_connection(&bus, state_rx, maintenance_rx));
    assert!(poll!(&mut monitor).is_pending());

    clock.set(outage + 30_000);
    states
        .send(Reconnecting {
            since_unix_ms: outage,
        })
        .unwrap();
    drop(maintenance);
    // The last state can arrive together with closure of the maintenance watch.
    assert!(poll!(&mut monitor).is_ready());
    assert!(bus.health().contains("maintenance_stopped"));

    bus.connect_failed(clock.now_ms());
    clock.set(outage + 50_000);
    bus.connect_failed(clock.now_ms());
    clock.set(outage + 60_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert!(health.detail.unwrap().contains("; bus_unreachable"));
    assert_eq!(health.metrics.unwrap()["bus_unreachable_age_ms"], 60_000);
}

#[tokio::test]
async fn a_start_needs_attention_only_after_thirty_seconds() {
    let (handler, _bus, clock) = setup();
    for (waited, status) in [(29_999, HealthStatus::Ok), (30_000, HealthStatus::Degraded)] {
        clock.set(STARTED_MS + waited);
        let health = handler.health().await;
        assert_eq!(health.status, status);
        assert_eq!(health.summary.as_deref(), Some("Starting up"));
    }
}

#[tokio::test]
async fn bus_outage_keeps_the_existing_degraded_reason() {
    let (handler, _bus, clock) = setup();
    clock.set(STARTED_MS + 60_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert_eq!(health.summary.as_deref(), Some("Starting up"));
    let detail = health.detail.unwrap();
    assert!(detail.starts_with("startup recovery pending"));
    assert!(detail.contains("; bus_unreachable"));
}

#[tokio::test]
async fn idle_disconnect_does_not_start_an_outage() {
    let (handler, bus, clock) = setup();
    handler.recover().await.unwrap();
    bus.observe_connection(Connected);
    bus.disconnect("idle");
    clock.set(STARTED_MS + 70_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert!(!health.detail.unwrap().contains("bus_unreachable"));
    assert!(health.metrics.unwrap()["bus_unreachable_age_ms"].is_null());

    bus.connect_failed(clock.now_ms());
    clock.set(STARTED_MS + 130_000);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert_eq!(health.metrics.unwrap()["bus_unreachable_age_ms"], 60_000);
}
