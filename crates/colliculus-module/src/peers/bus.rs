//! Optional local facts transport. Errors are fixed codes, never transport text.
#[cfg(all(test, feature = "test-fakes"))]
mod tests;
pub mod wakes;
use async_trait::async_trait;
use colliculus_core::usage::UsageService;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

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
pub struct BusSession {
    bus: RwLock<Option<Arc<dyn Bus>>>,
    health: Mutex<Health>,
    tasks: Mutex<tokio::task::JoinSet<()>>,
}

impl BusSession {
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
        *self.bus.write().unwrap() = Some(bus);
        self.health.lock().unwrap().connected = true;
    }

    pub fn health(&self) -> String {
        self.health.lock().unwrap().connected = self
            .bus
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|bus| bus.connected());
        serde_json::to_string(&*self.health.lock().unwrap()).unwrap_or_default()
    }

    pub fn disconnect(&self, reason: &'static str) {
        *self.bus.write().unwrap() = None;
        let mut h = self.health.lock().unwrap();
        h.connected = false;
        h.last_failure = Some(reason);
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
        let bus = self.bus.read().unwrap().clone();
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
        if let Some(record) = entry.record {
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
            let bus = self.bus.read().unwrap().clone();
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
                    loop {
                        match reader.next().await {
                            Ok(delivery) => {
                                let result = match &delivery.event {
                                    Ok(event) => handler.bus_wake(event).await,
                                    Err(reason) => Err(*reason),
                                };
                                let settled = match result {
                                    Ok(()) => delivery.settlement.ack().await,
                                    Err(reason) => {
                                        tracing::debug!(reason, "bus record terminated");
                                        delivery.settlement.term().await
                                    }
                                };
                                if let Err(code) = settled {
                                    self.health.lock().unwrap().last_failure = Some(code);
                                    break;
                                }
                            }
                            Err(code) => {
                                self.health.lock().unwrap().reader_reason = Some(code);
                                break;
                            }
                        }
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
}
