//! Scripted catalog answers without a network connection.

use super::*;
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
