//! A Local AI Engine that answers in the shapes of the real one, without any model.

use crate::peers::{
    local_speech::{LocalSpeech, LocalSpeechPeer, Presence},
    PeerError, PeerTransport,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit},
    describe::{Describe, Engine, Group, Kind, LatencyClass},
    objects::{verify_object, UploadAppendRequest, UploadBeginRequest},
    wire::reply_body,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

/// How the next submitted job goes.
pub enum LocalJob {
    /// It ends with this answer to `media.result`.
    Done(Value),
    /// It ends with this failure in `media.status`.
    Failed(Value),
    /// The submit itself is refused with this body.
    Refused(Value),
    /// It runs until it is cancelled.
    Endless,
}

struct Model {
    installed: bool,
    seconds_per_minute: Option<f64>,
    check_failed: bool,
    languages: Option<Vec<String>>,
}

struct Upload {
    facts: UploadBeginRequest,
    bytes: Vec<u8>,
    committed: bool,
}

struct State {
    presence: Presence,
    answers: bool,
    word_times: bool,
    models: BTreeMap<&'static str, Model>,
    script: VecDeque<LocalJob>,
    uploads: Vec<Upload>,
    jobs: Vec<(&'static str, Value)>,
    calls: Vec<(String, Value)>,
}

/// Its recordings and transcripts are test data, never Debug or log output.
pub struct LocalAiFake {
    state: Mutex<State>,
    /// Stands for the daemon's word that a module came or went.
    pub modules_changed: Notify,
}

impl fmt::Debug for LocalAiFake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalAiFake(<redacted>)")
    }
}

impl Default for LocalAiFake {
    /// A running engine without any model.
    fn default() -> Self {
        let model = || Model {
            installed: false,
            seconds_per_minute: None,
            check_failed: false,
            languages: None,
        };
        Self {
            state: Mutex::new(State {
                presence: Presence::Running,
                answers: true,
                word_times: false,
                models: [
                    ("qwen3-asr-1.7b", model()),
                    ("parakeet-tdt-0.6b-v3", model()),
                ]
                .into(),
                script: VecDeque::new(),
                uploads: vec![],
                jobs: vec![],
                calls: vec![],
            }),
            modules_changed: Notify::new(),
        }
    }
}

fn refused(code: &str, class: &str, field: Option<&str>) -> PeerError {
    let mut detail = json!({"class":class});
    if let Some(field) = field {
        detail["field"] = json!(field);
    }
    PeerError::Refused(json!({"code":code,"message":code,"detail":detail}))
}

/// The number in an id of this fake. Any other id gets one that nothing has.
fn number(id: &Value, prefix: &str) -> usize {
    id.as_str()
        .and_then(|id| id.strip_prefix(prefix)?.parse().ok())
        .unwrap_or(usize::MAX)
}

fn facts(model: &str) -> Engine {
    let engine = Engine::new(
        Kind::Transcribe,
        "local".into(),
        model.into(),
        true,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    )
    .with_max_input_bytes(256 * 1024 * 1024)
    .with_max_duration_ms(600_000);
    if model == "qwen3-asr-1.7b" {
        engine
            .with_languages(vec!["de".into(), "en".into()])
            .with_bias_limit(BiasLimit::new(BiasUnit::Phrase, 30))
    } else {
        engine.with_languages(vec!["bg".into(), "de".into(), "en".into()])
    }
}

impl LocalAiFake {
    pub fn client(self: &Arc<Self>) -> Arc<LocalSpeech> {
        Arc::new(LocalSpeech::new(self.clone()))
    }

    pub fn install(&self, model: &str, seconds_per_minute: Option<f64>) {
        let mut state = self.state.lock().unwrap();
        let model = state.models.get_mut(model).expect("a known model");
        model.installed = true;
        model.seconds_per_minute = seconds_per_minute;
    }

    #[cfg(test)]
    pub(crate) fn set_languages(&self, model: &str, languages: &str) {
        self.state
            .lock()
            .unwrap()
            .models
            .get_mut(model)
            .expect("a known model")
            .languages = Some(languages.split_whitespace().map(str::to_owned).collect());
    }

    pub fn remove(&self, model: &str) {
        let mut state = self.state.lock().unwrap();
        state
            .models
            .get_mut(model)
            .expect("a known model")
            .installed = false;
    }

    pub fn fail_check(&self, model: &str) {
        let mut state = self.state.lock().unwrap();
        state
            .models
            .get_mut(model)
            .expect("a known model")
            .check_failed = true;
    }

    pub fn set_presence(&self, presence: Presence) {
        self.state.lock().unwrap().presence = presence;
    }

    /// Whether calls get an answer. The module counts as running either way.
    pub fn set_answers(&self, answers: bool) {
        self.state.lock().unwrap().answers = answers;
    }

    #[cfg(test)]
    pub(crate) fn set_word_times(&self, supported: bool) {
        self.state.lock().unwrap().word_times = supported;
    }

    pub fn script(&self, jobs: impl IntoIterator<Item = LocalJob>) {
        self.state.lock().unwrap().script.extend(jobs);
    }

    pub fn calls(&self, method: &str) -> Vec<Value> {
        let state = self.state.lock().unwrap();
        state
            .calls
            .iter()
            .filter(|(called, _)| called == method)
            .map(|(_, params)| params.clone())
            .collect()
    }

    /// The recordings as they arrived.
    pub fn recordings(&self) -> Vec<Vec<u8>> {
        let state = self.state.lock().unwrap();
        state
            .uploads
            .iter()
            .filter(|upload| upload.committed)
            .map(|upload| upload.bytes.clone())
            .collect()
    }
}

impl State {
    fn catalog(&self) -> Value {
        let rows: Vec<_> = self
            .models
            .iter()
            .map(|(id, model)| {
                let check = if !model.installed {
                    Value::Null
                } else if model.check_failed {
                    json!({"state":"failed","check_id":"example-check","reason":"example"})
                } else {
                    json!({"state":"passed"})
                };
                let mut row = json!({"id":id,"task":"transcribe",
                    "install_state":if model.installed {"installed"} else {"not_installed"},
                    "backends":[
                        {"backend":"cuda","runnable":false,"installed":false,"self_check":null},
                        {"backend":"metal","runnable":true,"installed":model.installed,"self_check":check},
                    ]});
                if let Some(seconds) = model.seconds_per_minute {
                    row["seconds_per_minute"] = json!(seconds);
                }
                row
            })
            .collect();
        json!({"catalog_revision":1,"models":rows})
    }

    fn upload(&mut self, id: &Value) -> Result<&mut Upload, PeerError> {
        self.uploads
            .get_mut(number(id, "upload-"))
            .ok_or_else(|| refused("unknown_upload", "permanent", None))
    }

    fn submit(&mut self, params: &Value) -> Result<Value, PeerError> {
        let model = params["model"].as_str().unwrap_or_default();
        let input = &params["input"];
        let known = self
            .models
            .get(model)
            .ok_or_else(|| refused("unsupported", "permanent", Some("model")))?;
        if !known.installed {
            return Err(refused("model_not_installed", "permanent", None));
        }
        if model != "qwen3-asr-1.7b" && input.get("bias").is_some() {
            return Err(refused("unsupported", "permanent", Some("input.bias")));
        }
        if !self.word_times && input.get("words").is_some() {
            return Err(refused("invalid_params", "permanent", Some("input.words")));
        }
        if !self.upload(&input["audio"]["object_id"])?.committed {
            return Err(refused("upload_not_committed", "permanent", None));
        }
        let (status, answer) = match self.script.pop_front().expect("an unexpected job") {
            LocalJob::Done(output) => ("done", output),
            LocalJob::Failed(failure) => ("failed", failure),
            LocalJob::Refused(body) => return Err(PeerError::Refused(body)),
            LocalJob::Endless => ("running", Value::Null),
        };
        self.jobs.push((status, answer));
        Ok(json!({"job_id":format!("local-{}", self.jobs.len() - 1)}))
    }

    fn job(&mut self, params: &Value) -> Result<&mut (&'static str, Value), PeerError> {
        self.jobs
            .get_mut(number(&params["job_id"], "local-"))
            .ok_or_else(|| refused("unknown_job", "permanent", None))
    }

    fn answer(&mut self, method: &str, params: Value) -> Result<Value, PeerError> {
        Ok(match method {
            "models.catalog" => {
                assert_eq!(params, json!({"task":"transcribe"}));
                self.catalog()
            }
            "role.describe" => {
                let engines = self
                    .models
                    .iter()
                    .map(|(id, model)| {
                        let mut engine = facts(id);
                        if let Some(languages) = &model.languages {
                            engine.languages = Some(languages.clone());
                        }
                        engine
                    })
                    .collect();
                let mut groups = vec![Group::Jobs];
                if self.word_times {
                    groups.push(Group::WordTimes);
                }
                let describe = Describe::new(groups, engines).with_jobs_survive_restart(false);
                serde_json::to_value(describe).unwrap()
            }
            "media.upload_begin" => {
                self.uploads.push(Upload {
                    facts: serde_json::from_value(params).unwrap(),
                    bytes: vec![],
                    committed: false,
                });
                json!({"upload_id":format!("upload-{}", self.uploads.len() - 1)})
            }
            "media.upload_append" => {
                let append: UploadAppendRequest = serde_json::from_value(params).unwrap();
                let upload = self.upload(&json!(append.upload_id))?;
                assert_eq!(append.offset, upload.bytes.len() as u64);
                upload.bytes.extend(STANDARD.decode(append.data).unwrap());
                json!({"received":upload.bytes.len()})
            }
            "media.upload_commit" => {
                let upload = self.upload(&params["upload_id"])?;
                verify_object(&upload.bytes, upload.facts.bytes, &upload.facts.sha256).unwrap();
                upload.committed = true;
                json!({"state":"committed","sha256":upload.facts.sha256,
                    "mime":upload.facts.mime,"bytes":upload.facts.bytes})
            }
            "media.prepare" => json!({}),
            "media.submit" => self.submit(&params)?,
            "media.status" => {
                let (status, answer) = self.job(&params)?;
                let mut reply = json!({"status":status});
                if *status == "failed" {
                    reply["failure"] = answer.clone();
                }
                reply
            }
            "media.result" => match self.job(&params)? {
                ("done", output) => output.clone(),
                _ => return Err(refused("job_not_done", "transient", None)),
            },
            "media.cancel" => {
                let job = self.job(&params)?;
                if job.0 == "running" {
                    job.0 = "cancelled";
                }
                json!({"status":job.0})
            }
            _ => panic!("the Local AI Engine has no {method}"),
        })
    }
}

#[async_trait]
impl PeerTransport for LocalAiFake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let mut state = self.state.lock().unwrap();
        state.calls.push((method.into(), params.clone()));
        if state.presence != Presence::Running || !state.answers {
            return Err(PeerError::Unavailable);
        }
        let answer = state.answer(method, params)?;
        reply_body(&answer).map_err(|_| PeerError::InvalidReply)
    }
}

#[async_trait]
impl LocalSpeechPeer for LocalAiFake {
    async fn presence(&self) -> Result<Presence, PeerError> {
        Ok(self.state.lock().unwrap().presence)
    }

    async fn watch(&self, changed: &Notify) {
        loop {
            self.modules_changed.notified().await;
            changed.notify_one();
        }
    }
}
