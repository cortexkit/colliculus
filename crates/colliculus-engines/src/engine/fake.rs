//! Scripted attempts use the same request and report boundary as vendor adapters.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_role_media::{
    describe::Kind,
    errors::{Failure, Refusal},
    jobs::JobOutput,
    usage::Measurement,
};
use cortexkit_role_media_conformance::{
    peers::RecordingVendor,
    subject::{Script, ScriptStep},
};
use serde_json::{json, Value};
use tokio::sync::watch;

use super::{
    cancel::{CancelError, CancelSlot},
    polled::{self, Reference},
    ClassifiedOutcome, Engine, EngineFailure, EngineReport, EngineRequest,
};

#[derive(Default)]
struct Model {
    script: Script,
    steps: VecDeque<ScriptStep>,
    inputs: Vec<Value>,
    held: bool,
    releases: u64,
}

#[derive(Clone)]
pub struct ScriptedEngine {
    models: Arc<Mutex<BTreeMap<String, Model>>>,
    changed: watch::Sender<()>,
    vendor: Arc<Mutex<RecordingVendor>>,
}

impl Default for ScriptedEngine {
    fn default() -> Self {
        Self {
            models: Arc::default(),
            changed: watch::channel(()).0,
            vendor: Arc::new(Mutex::new(RecordingVendor::new())),
        }
    }
}

impl ScriptedEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_vendor(&self, vendor: RecordingVendor) {
        *self.vendor.lock().unwrap() = vendor;
    }

    pub fn script_engine(&self, model: &str, mut script: Script) {
        let mut models = self.models.lock().unwrap();
        let state = models.entry(model.into()).or_default();
        state.steps = std::mem::take(&mut script.steps).into();
        state.script = script;
    }

    pub fn engine_inputs(&self, model: &str) -> Vec<Value> {
        self.models
            .lock()
            .unwrap()
            .get(model)
            .map(|m| m.inputs.clone())
            .unwrap_or_default()
    }

    pub fn hold_engine(&self, model: &str) {
        self.models
            .lock()
            .unwrap()
            .entry(model.into())
            .or_default()
            .held = true;
    }

    pub fn release_engine(&self, model: &str) {
        let mut models = self.models.lock().unwrap();
        let state = models.entry(model.into()).or_default();
        state.held = false;
        state.releases += 1;
        self.changed.send_replace(());
    }

    async fn wait_for_release(&self, model: &str, paused_at: Option<u64>) {
        let mut changed = self.changed.subscribe();
        loop {
            let blocked = {
                let models = self.models.lock().unwrap();
                let state = models.get(model).unwrap();
                paused_at.map_or(state.held, |generation| state.releases == generation)
            };
            if !blocked {
                return;
            }
            // Subscribe before checking state so a release cannot be lost between them.
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    async fn vendor_job(
        &self,
        request: &EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<JobOutput, EngineFailure> {
        let vendor = self.vendor.lock().unwrap().clone();
        let credential = request.credential.as_ref().ok_or_else(malformed)?;
        let storage = request.vendor_job.as_ref();
        let job = Reference::load(storage, credential)?
            .unwrap_or_else(|| Reference::new(vendor.start_job(), request.url.clone()));
        let id = job.id.as_deref().ok_or_else(malformed)?;
        cancel.register({
            let (vendor, id) = (vendor.clone(), id.to_owned());
            async move { vendor.cancel_job(&id).map_err(|_| CancelError::Refused) }
        });
        job.save(storage, credential.expose());
        polled::until_over(
            Duration::from_millis(10),
            polled::QUESTION,
            Some(cancel),
            None,
            || async { vendor.job_output(id).map_err(|_| malformed().into()) },
            |reply| {
                reply
                    .map(|value| serde_json::from_value(value).map_err(|_| malformed().into()))
                    .transpose()
            },
        )
        .await
    }
}

fn malformed() -> EngineFailure {
    EngineFailure::Classified {
        outcome: ClassifiedOutcome::MalformedReply,
        message: "scripted reply does not decode as a job result".into(),
        provider_code: None,
        retry_after_ms: None,
    }
}

fn default_output(kind: &Kind) -> Result<JobOutput, EngineFailure> {
    let mut media = json!({"mime":"audio/wav", "data":"AA==", "bytes":1,
        "sha256":"6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d"});
    let value = match kind {
        Kind::Transcribe => json!({"text":"fixture transcript", "words":[], "no_speech":false}),
        Kind::Synthesize => json!({"audio":media}),
        Kind::Image => {
            media["mime"] = json!("image/png");
            json!({"images":[media]})
        }
        Kind::Video => {
            media["mime"] = json!("video/mp4");
            json!({"video":media})
        }
        _ => return Err(malformed()),
    };
    serde_json::from_value(value).map_err(|_| malformed())
}

#[async_trait]
impl Engine for ScriptedEngine {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(self
            .models
            .lock()
            .unwrap()
            .get(&request.request.model)
            .and_then(|model| model.script.decoded_duration_ms)
            .unwrap_or(request.decoded_duration_ms))
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.run_with_cancel(request, &CancelSlot::default()).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        if request
            .vendor_job
            .as_ref()
            .and_then(|job| job.saved())
            .is_some()
        {
            return Ok(EngineReport::new(
                self.vendor_job(&request, cancel).await,
                None,
                None,
                request.decoded_duration_ms,
            ));
        }
        let model = &request.request.model;
        self.models
            .lock()
            .unwrap()
            .entry(model.clone())
            .or_default();
        self.wait_for_release(model, None).await;
        let script = {
            let mut models = self.models.lock().unwrap();
            let state = models.get_mut(model).unwrap();
            let mut input = serde_json::to_value(&request.request.input).unwrap();
            // Record only what the adapter received, not bias the caller requested but gating dropped.
            if let Some(input) = input.as_object_mut() {
                input.remove("bias");
                if !request.terms.is_empty() {
                    input.insert("bias".into(), json!({"terms":request.terms}));
                }
            }
            state.inputs.push(input);
            state.script.clone()
        };
        let outcome = loop {
            let (step, generation) = {
                let mut models = self.models.lock().unwrap();
                let state = models.get_mut(model).unwrap();
                (state.steps.pop_front(), state.releases)
            };
            match step {
                Some(ScriptStep::VendorJob) => break self.vendor_job(&request, cancel).await,
                Some(ScriptStep::Pause) => self.wait_for_release(model, Some(generation)).await,
                Some(ScriptStep::Failure(value)) => {
                    break Err(serde_json::from_value::<Failure>(value)
                        .map(EngineFailure::Passthrough)
                        .unwrap_or_else(|_| malformed()));
                }
                Some(ScriptStep::Output(value) | ScriptStep::Final(value)) => {
                    break serde_json::from_value(value).map_err(|_| malformed());
                }
                Some(ScriptStep::Partial(_) | ScriptStep::Progress(_)) => {}
                Some(_) => break Err(malformed()),
                None => break default_output(&request.request.kind),
            }
        };
        let measurements = script
            .measurements
            .filter(|values| !values.is_empty())
            .map(|values| {
                values
                    .into_iter()
                    .map(serde_json::from_value::<Measurement>)
                    .collect::<Result<Vec<_>, _>>()
            });
        let (outcome, measurements) = match measurements {
            Some(Ok(values)) => (outcome, Some(values)),
            Some(Err(_)) => (Err(malformed()), None),
            None => (outcome, None),
        };
        Ok(EngineReport::new(
            outcome,
            measurements,
            script.vendor_request_id,
            script
                .decoded_duration_ms
                .unwrap_or(request.decoded_duration_ms),
        ))
    }
}
