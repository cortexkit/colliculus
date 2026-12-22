//! Scripted catalog answers without a network connection.

use super::*;
use fusiform_protocol::{
    catalog_trust::{CatalogTrustFormat, CatalogTrustState},
    CatalogTrust,
};
use std::collections::VecDeque;
use tokio::sync::Semaphore;

type ReadCall = (String, String, Vec<String>);
type Answer = Result<CatalogAnswer, CatalogError>;

struct Step {
    answer: Answer,
    release: Option<Arc<Semaphore>>,
}

pub struct RecordingCatalog {
    entries: Mutex<BTreeMap<CatalogKey, CatalogAnswer>>,
    steps: Mutex<VecDeque<Step>>,
    calls: Mutex<Vec<ReadCall>>,
    started: watch::Sender<usize>,
}

impl Default for RecordingCatalog {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            steps: Mutex::default(),
            calls: Mutex::default(),
            started: watch::channel(0).0,
        }
    }
}

impl RecordingCatalog {
    pub fn set(&self, provider: &str, model: &str, answer: CatalogAnswer) {
        self.entries
            .lock()
            .unwrap()
            .insert((provider.into(), model.into()), answer);
    }

    pub fn set_priced(&self, row: &EngineRow, wire_api: &str) {
        self.set(
            &row.engine.provider,
            &row.engine.model,
            CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(0),
                value: CatalogValue::Entry(CatalogEntry {
                    pricing: Default::default(),
                    decommissioned: false,
                    wire_api: Some(wire_api.into()),
                    price_states: row
                        .rate_keys
                        .iter()
                        .map(|key| (key.clone(), "priced".into()))
                        .collect(),
                }),
            },
        );
    }

    pub fn push(&self, answer: Answer) {
        self.steps.lock().unwrap().push_back(Step {
            answer,
            release: None,
        });
    }

    /// Forget a model's answer, so its reads fail as unavailable until `set`.
    pub fn remove(&self, provider: &str, model: &str) {
        self.entries
            .lock()
            .unwrap()
            .remove(&(provider.into(), model.into()));
    }

    pub fn push_blocked(&self, answer: Answer) -> Arc<Semaphore> {
        let release = Arc::new(Semaphore::new(0));
        self.steps.lock().unwrap().push_back(Step {
            answer,
            release: Some(release.clone()),
        });
        release
    }

    pub fn calls(&self) -> Vec<ReadCall> {
        self.calls.lock().unwrap().clone()
    }

    pub async fn wait_for_calls(&self, count: usize) {
        self.started
            .subscribe()
            .wait_for(|started| *started >= count)
            .await
            .unwrap();
    }
}

/// The id `ScriptedTrust` starts with.
pub const FIRST_TRUST_ID: &str = "0123456789abcdef0123456789abcdef";

type StatusAnswer = Result<Option<CatalogTrust>, CatalogError>;

/// A trust file and a status answer that tests change while work runs.
pub struct ScriptedTrust {
    file: Mutex<Result<CatalogTrust, std::io::ErrorKind>>,
    status: Mutex<StatusAnswer>,
    asked: std::sync::atomic::AtomicUsize,
}

pub fn trust(state: CatalogTrustState, id: &str, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: id.into(),
        since_ms,
        key_list_seq: 0,
        reason: String::new(),
    }
}

impl ScriptedTrust {
    /// Verified since the store was upgraded, so that copies without an id,
    /// which most fixtures save, may be used.
    pub fn verified() -> Arc<Self> {
        Self::with_file(Ok(trust(CatalogTrustState::Verified, FIRST_TRUST_ID, 0)))
    }

    /// An older Model Catalog: no trust file, and a status without trust.
    pub fn not_served() -> Arc<Self> {
        let trust = Self::with_file(Err(std::io::ErrorKind::NotFound));
        trust.set_status(Ok(None));
        trust
    }

    pub fn with_file(file: Result<CatalogTrust, std::io::ErrorKind>) -> Arc<Self> {
        Arc::new(Self {
            file: Mutex::new(file),
            status: Mutex::new(Err(CatalogError::Unavailable)),
            asked: Default::default(),
        })
    }

    pub fn set_file(&self, file: Result<CatalogTrust, std::io::ErrorKind>) {
        *self.file.lock().unwrap() = file;
    }

    pub fn withdraw(&self) {
        self.set_file(Ok(trust(
            CatalogTrustState::Withdrawn,
            "deadbeefdeadbeefdeadbeefdeadbeef",
            5,
        )));
    }

    pub fn set_status(&self, status: StatusAnswer) {
        *self.status.lock().unwrap() = status;
    }

    pub fn asked(&self) -> usize {
        self.asked.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl TrustSource for ScriptedTrust {
    fn file(&self) -> std::io::Result<CatalogTrust> {
        self.file.lock().unwrap().clone().map_err(Into::into)
    }

    async fn status(&self) -> StatusAnswer {
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.status.lock().unwrap().clone()
    }
}

#[async_trait]
impl CatalogSource for RecordingCatalog {
    async fn get(&self, provider: &str, model: &str, rate_keys: &[String]) -> Answer {
        let step = self.steps.lock().unwrap().pop_front();
        let count = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((provider.into(), model.into(), rate_keys.to_vec()));
            calls.len()
        };
        self.started.send_replace(count);
        if let Some(step) = step {
            if let Some(release) = step.release {
                release.acquire().await.unwrap().forget();
            }
            step.answer
        } else {
            self.entries
                .lock()
                .unwrap()
                .get(&(provider.into(), model.into()))
                .cloned()
                .ok_or(CatalogError::Unavailable)
        }
    }
}
