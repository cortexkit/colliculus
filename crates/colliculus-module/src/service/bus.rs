use crate::peers::bus::{Bus, BusSession, Delivery, Event, Reader, Settlement};
use async_trait::async_trait;
use colliculus_core::clock::Clock;
use cortexkit_bus_client::{BusClient, BusClientOptions, ConnectionState, EventItem};
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;

struct LocalBus(BusClient);

#[async_trait]
impl Bus for LocalBus {
    fn connected(&self) -> bool {
        self.0.connection().client().connection_state() == async_nats::connection::State::Connected
    }
    async fn publish(&self, event: &str, id: &str, body: Vec<u8>) -> Result<bool, &'static str> {
        self.0
            .publish_event(event, 1, None, id, body)
            .await
            .map(|receipt| receipt.duplicate())
            .map_err(|_| "publish_failed")
    }
    async fn attach(&self) -> Result<Box<dyn Reader>, &'static str> {
        self.0
            .event_reader("m_colliculus_events")
            .await
            .map(|reader| Box::new(LocalReader(reader)) as Box<dyn Reader>)
            .map_err(|_| "reader_attach_failed")
    }
}

struct LocalReader(cortexkit_bus_client::EventReader);
struct LocalSettlement(EventItem);

#[async_trait]
impl Reader for LocalReader {
    async fn next(&mut self) -> Result<Delivery, &'static str> {
        let item = self.0.next().await.map_err(|_| "reader_transport")?;
        let event = match &item {
            EventItem::Delivery(d) if d.subject.reader.is_none() => Ok(Event {
                module: d.subject.module.clone(),
                event: d.subject.event.clone(),
                version: d.subject.version,
                body: d.body.to_vec(),
                headers: d
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            }),
            EventItem::Malformed(d) => Err(match d.reason {
                cortexkit_bus_client::MalformedReason::MissingMsgId => "missing_msg_id",
                cortexkit_bus_client::MalformedReason::BadSubject => "bad_subject",
                cortexkit_bus_client::MalformedReason::BadMetadata => "bad_metadata",
                _ => "malformed_record",
            }),
            _ => Err("unknown_subject"),
        };
        Ok(Delivery {
            event,
            settlement: Box::new(LocalSettlement(item)),
        })
    }
}

#[async_trait]
impl Settlement for LocalSettlement {
    async fn ack(&self) -> Result<(), &'static str> {
        match &self.0 {
            EventItem::Delivery(d) => d.ack().await.map_err(|_| "ack_failed"),
            _ => Err("invalid_ack"),
        }
    }
    async fn term(&self) -> Result<(), &'static str> {
        match &self.0 {
            EventItem::Delivery(d) => d.term().await,
            EventItem::Malformed(d) => d.term().await,
            _ => return Err("unknown_record"),
        }
        .map_err(|_| "term_failed")
    }
}

pub(super) fn bus_client_options() -> BusClientOptions {
    let mut options = BusClientOptions::new("colliculus").expect("valid module name");
    // Let the connection loop own startup backoff so health records failed attempts promptly.
    options.startup_grace = Duration::ZERO;
    options
}

pub(super) async fn connect(
    session: Arc<BusSession>,
    consumer: Arc<subc_client_rs::SubcConsumer>,
    clock: &dyn Clock,
) {
    let mut delay = Duration::from_millis(250);
    loop {
        let attempted_ms = clock.now_ms();
        match BusClient::connect(consumer.clone(), bus_client_options()).await {
            Ok(client) => {
                let states = client.connection_state();
                let changes = client.connection_changes();
                session.install(Arc::new(LocalBus(client)));
                watch_connection(&session, states, changes).await;
                delay = Duration::from_millis(250);
            }
            Err(_) => session.connect_failed(attempted_ms),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(120));
    }
}

pub(super) async fn watch_connection(
    session: &BusSession,
    mut states: watch::Receiver<ConnectionState>,
    mut replacements: watch::Receiver<u64>,
) {
    loop {
        session.observe_connection(*states.borrow_and_update());
        tokio::select! {
            // Record an unseen state before handling maintenance shutdown.
            biased;
            result = states.changed() => if result.is_err() { break; },
            // The maintenance task owns the sender that announces replacement
            // connections. When it drops the sender, the caller must rebuild.
            result = replacements.changed() => if result.is_err() { break; },
        }
    }
    session.disconnect("maintenance_stopped");
}
