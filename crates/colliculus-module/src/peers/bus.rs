//! Optional local facts transport. Errors are fixed codes, never transport text.
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
pub mod wakes;
use async_trait::async_trait;
use colliculus_core::usage::UsageService;
use cortexkit_bus_client::ConnectionState;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use wakes::Wake;

#[derive(Clone)]
pub struct Event {
    pub module: String,
    pub event: String,
    pub version: u32,
    pub body: Vec<u8>,
    pub headers: BTreeMap<String, String>,
}

#[async_trait]
pub trait Settlement: Send + Sync {
    async fn ack(&self) -> Result<(), &'static str>;
    async fn term(&self) -> Result<(), &'static str>;
}

pub struct Delivery {
    pub event: Result<Event, &'static str>,
    pub settlement: Box<dyn Settlement>,
}

#[async_trait]
pub trait Reader: Send {
    async fn next(&mut self) -> Result<Delivery, &'static str>;
}

#[async_trait]
pub trait Bus: Send + Sync {
    fn connected(&self) -> bool {
        true
    }
    async fn publish(&self, event: &str, id: &str, body: Vec<u8>) -> Result<bool, &'static str>;
    async fn attach(&self) -> Result<Box<dyn Reader>, &'static str>;
}

#[derive(Default, Serialize)]
pub struct Health {
    pub connected: bool,
    /// Whether the last valid routing description advertised `route_fact_stream`.
    pub route_fact_stream: bool,
    /// Direct routing observation attempts, including refused and unanswered calls.
    pub observations_direct: u64,
    pub published: u64,
    pub publish_failures: u64,
    pub excluded_oversize: u64,
    pub excluded_raw: u64,
    pub last_failure: Option<&'static str>,
    pub reader_attached: bool,
    pub reader_reason: Option<&'static str>,
}

#[derive(Default)]
struct Connection {
    bus: Option<Arc<dyn Bus>>,
    unreachable_since_ms: Option<u64>,
}

#[derive(Default)]
pub struct BusSession {
    connection: RwLock<Connection>,
    health: Mutex<Health>,
    tasks: Mutex<tokio::task::JoinSet<()>>,
}

impl BusSession {
    pub(crate) fn starting_at(started_ms: u64) -> Self {
        Self {
            connection: RwLock::new(Connection {
                unreachable_since_ms: Some(started_ms),
                ..Connection::default()
            }),
            ..Self::default()
        }
    }

    pub fn set_route_fact_stream(&self, enabled: bool) {
        self.health.lock().unwrap().route_fact_stream = enabled;
    }

    pub fn record_direct_observation(&self) {
        self.health.lock().unwrap().observations_direct += 1;
    }

    pub fn publish_background(self: &Arc<Self>, event: &'static str, id: String, body: Vec<u8>) {
        let session = self.clone();
        let mut tasks = self.tasks.lock().unwrap();
        while tasks.try_join_next().is_some() {}
        tasks.spawn(async move {
            let _ = session.publish(event, &id, body).await;
        });
    }

    pub async fn shutdown(&self) {
        let mut tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        tasks.shutdown().await;
    }

    pub fn install(&self, bus: Arc<dyn Bus>) {
        *self.connection.write().unwrap() = Connection {
            bus: Some(bus),
            unreachable_since_ms: None,
        };
    }

    pub(crate) fn observe_connection(&self, state: ConnectionState) {
        // Use the client's timestamp: a watch can skip a brief Connected
        // state, but the next outage has its own start time.
        let since = match state {
            ConnectionState::Connected => None,
            ConnectionState::Reconnecting { since_unix_ms } => Some(since_unix_ms),
            _ => return,
        };
        self.connection.write().unwrap().unreachable_since_ms = since;
    }

    pub(crate) fn connect_failed(&self, attempted_ms: u64) {
        self.connection
            .write()
            .unwrap()
            .unreachable_since_ms
            .get_or_insert(attempted_ms);
        self.health.lock().unwrap().last_failure = Some("connect_failed");
    }

    pub fn health(&self) -> String {
        self.health_snapshot().0
    }

    pub(crate) fn health_snapshot(&self) -> (String, Option<u64>) {
        let connection = self.connection.read().unwrap();
        let mut health = self.health.lock().unwrap();
        health.connected = connection.bus.as_ref().is_some_and(|bus| bus.connected());
        (
            serde_json::to_string(&*health).unwrap_or_default(),
            connection.unreachable_since_ms,
        )
    }

    pub fn disconnect(&self, reason: &'static str) {
        // Dropping a client is not itself a failed connection attempt.
        self.connection.write().unwrap().bus = None;
        self.health.lock().unwrap().last_failure = Some(reason);
    }

    fn bus(&self) -> Option<Arc<dyn Bus>> {
        self.connection.read().unwrap().bus.clone()
    }

    pub async fn publish(
        &self,
        event: &str,
        id: &str,
        body: Vec<u8>,
    ) -> Result<bool, &'static str> {
        self.publish_with_budget(event, id, body, Duration::from_secs(2))
            .await
    }

    pub async fn publish_with_budget(
        &self,
        event: &str,
        id: &str,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<bool, &'static str> {
        let bus = self.bus();
        let result = if body.len() > 4096 {
            Err("body_too_large")
        } else if let Some(bus) = bus {
            tokio::time::timeout(budget, bus.publish(event, id, body))
                .await
                .unwrap_or(Err("publish_timeout"))
        } else {
            Err("bus_unavailable")
        };
        let mut health = self.health.lock().unwrap();
        match result {
            Ok(_) => health.published += 1,
            Err(code) => {
                health.publish_failures += 1;
                health.last_failure = Some(code);
            }
        }
        result
    }

    pub async fn publish_usage_once(&self, usage: &dyn UsageService) -> Result<bool, &'static str> {
        let Some(entry) = usage.bus_next().await.map_err(|_| "usage_store")? else {
            return Ok(false);
        };
        if let Some(mut record) = entry.record {
            // Bus events wake the feed reader; they do not negotiate its catalog capability.
            if record.job_id.is_some() {
                record.incomplete = false;
            }
            let body = serde_json::to_vec(&record).map_err(|_| "usage_encode")?;
            if body.len() > 4096 {
                self.health.lock().unwrap().excluded_oversize += 1;
                tracing::info!(record_id = %record.record_id, reason = "body_too_large", "usage excluded from bus");
            } else {
                self.publish("usage_recorded", &record.record_id, body)
                    .await?;
            }
        } else {
            self.health.lock().unwrap().excluded_raw += 1;
            tracing::info!(
                seq = entry.seq,
                reason = "raw_entry",
                "usage excluded from bus"
            );
        }
        usage
            .bus_advance(entry.seq)
            .await
            .map_err(|_| "usage_cursor")?;
        Ok(true)
    }

    pub async fn run_usage(&self, usage: Arc<dyn UsageService>) {
        let wake = usage.bus_wake().unwrap_or_default();
        let mut delay = Duration::from_millis(250);
        loop {
            match self.publish_usage_once(usage.as_ref()).await {
                Ok(true) => {
                    delay = Duration::from_millis(250);
                    continue;
                }
                Ok(false) => {
                    tokio::select! { _ = wake.notified() => {}, _ = tokio::time::sleep(Duration::from_secs(5)) => {} }
                }
                Err(_) => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(120));
                }
            }
        }
    }

    pub async fn run_reader(&self, handler: &crate::service::Handler) {
        let mut delay = Duration::from_millis(250);
        let mut logged = false;
        loop {
            let bus = self.bus();
            let attached = match bus {
                Some(bus) => bus.attach().await,
                None => Err("bus_unavailable"),
            };
            match attached {
                Ok(mut reader) => {
                    {
                        let mut h = self.health.lock().unwrap();
                        h.reader_attached = true;
                        h.reader_reason = None;
                    }
                    delay = Duration::from_millis(250);
                    logged = false;
                    let (catalog, changes) = mpsc::unbounded_channel();
                    let (trust, trust_changes) = mpsc::unbounded_channel();
                    // Reading events and refreshing go on side by side, so a slow
                    // Model Catalog can't keep a turn or a board from a live call.
                    // What isn't confirmed when one of them ends is delivered again.
                    tokio::select! {
                        () = self.read_events(reader.as_mut(), handler, &catalog, &trust) => {}
                        () = self.confirm_refreshed(handler, Wake::Catalog, changes) => {}
                        () = self.confirm_refreshed(handler, Wake::CatalogTrust, trust_changes) => {}
                    }
                }
                Err(code) => {
                    self.health.lock().unwrap().reader_reason = Some(code);
                    if !logged {
                        tracing::info!(
                            reason = code,
                            "bus reader unavailable; retaining snapshots and timers"
                        );
                        logged = true;
                    }
                }
            }
            self.health.lock().unwrap().reader_attached = false;
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(120));
        }
    }

    /// Handles events until the reader fails or one can't be settled. Catalog
    /// events are only passed on; `confirm_refreshed` settles them.
    async fn read_events(
        &self,
        reader: &mut dyn Reader,
        handler: &crate::service::Handler,
        catalog: &UnboundedSender<Box<dyn Settlement>>,
        trust: &UnboundedSender<Box<dyn Settlement>>,
    ) {
        loop {
            let Delivery { event, settlement } = match reader.next().await {
                Ok(delivery) => delivery,
                Err(code) => {
                    self.health.lock().unwrap().reader_reason = Some(code);
                    return;
                }
            };
            let settled = match event.and_then(|event| Wake::decode(&event)) {
                // Sending can't fail: the receivers live as long as this future.
                Ok(Wake::Catalog) => {
                    let _ = catalog.send(settlement);
                    continue;
                }
                Ok(Wake::CatalogTrust) => {
                    let _ = trust.send(settlement);
                    continue;
                }
                Ok(Wake::LocalModels) => {
                    handler.local_models_wake();
                    settlement.ack().await
                }
                Ok(wake) => {
                    handler.call_wake(&wake);
                    settlement.ack().await
                }
                Err(reason) => {
                    tracing::debug!(reason, "bus record terminated");
                    settlement.term().await
                }
            };
            if let Err(code) = settled {
                self.health.lock().unwrap().last_failure = Some(code);
                return;
            }
        }
    }

    /// Refreshes once for all events that have arrived, then confirms them. Events
    /// that arrive during a refresh share the next one, because the running one may
    /// already have read what they announce. Ends when an event can't be confirmed.
    async fn confirm_refreshed(
        &self,
        handler: &crate::service::Handler,
        wake: Wake,
        mut events: UnboundedReceiver<Box<dyn Settlement>>,
    ) {
        const EVENTS_PER_REFRESH: usize = 1_000;
        let mut arrived = Vec::new();
        while events.recv_many(&mut arrived, EVENTS_PER_REFRESH).await > 0 {
            handler.catalog_wake(&wake).await;
            for settlement in arrived.drain(..) {
                if let Err(code) = settlement.ack().await {
                    self.health.lock().unwrap().last_failure = Some(code);
                    return;
                }
            }
        }
    }
}
