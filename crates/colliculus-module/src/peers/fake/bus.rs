use crate::peers::bus::{Bus, Delivery, Reader, Settlement};
use async_trait::async_trait;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::Notify;

#[derive(Clone, Debug, PartialEq)]
pub struct Published {
    pub event: String,
    pub id: String,
    pub body: Vec<u8>,
}

#[derive(Default)]
pub struct RecordingBus {
    pub failed: AtomicBool,
    pub hung: AtomicBool,
    pub attach_failed: AtomicBool,
    pub attempts: Mutex<Vec<Published>>,
    pub results: Mutex<VecDeque<Result<bool, &'static str>>>,
    pub attachments: AtomicUsize,
    queue: Arc<Mutex<VecDeque<Delivery>>>,
    ready: Arc<Notify>,
}

impl RecordingBus {
    pub fn push(&self, delivery: Delivery) {
        self.queue.lock().unwrap().push_back(delivery);
        self.ready.notify_one();
    }
}

#[async_trait]
impl Bus for RecordingBus {
    fn connected(&self) -> bool {
        !self.failed.load(Ordering::Acquire)
    }
    async fn publish(&self, event: &str, id: &str, body: Vec<u8>) -> Result<bool, &'static str> {
        self.attempts.lock().unwrap().push(Published {
            event: event.into(),
            id: id.into(),
            body,
        });
        if self.hung.load(Ordering::Acquire) {
            return std::future::pending().await;
        }
        if self.failed.load(Ordering::Acquire) {
            return Err("fake_bus_down");
        }
        self.results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(false))
    }
    async fn attach(&self) -> Result<Box<dyn Reader>, &'static str> {
        self.attachments.fetch_add(1, Ordering::AcqRel);
        if self.attach_failed.load(Ordering::Acquire) {
            return Err("fake_not_found");
        }
        Ok(Box::new(RecordingReader {
            queue: self.queue.clone(),
            ready: self.ready.clone(),
        }))
    }
}

struct RecordingReader {
    queue: Arc<Mutex<VecDeque<Delivery>>>,
    ready: Arc<Notify>,
}
#[async_trait]
impl Reader for RecordingReader {
    async fn next(&mut self) -> Result<Delivery, &'static str> {
        loop {
            let notified = self.ready.notified();
            if let Some(delivery) = self.queue.lock().unwrap().pop_front() {
                return Ok(delivery);
            }
            notified.await;
        }
    }
}

#[derive(Default)]
pub struct RecordingSettlement {
    pub acks: AtomicUsize,
    pub terms: AtomicUsize,
}
#[async_trait]
impl Settlement for Arc<RecordingSettlement> {
    async fn ack(&self) -> Result<(), &'static str> {
        self.acks.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
    async fn term(&self) -> Result<(), &'static str> {
        self.terms.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}
