//! Client of the Local AI Engine, the module that turns speech into text on this
//! computer.
//!
//! It serves the same media contract as this module does: a recording is uploaded to it,
//! a job is submitted, and its status is asked until it is over. So apps talk only to
//! this module, whoever does the work. Nothing here costs money, needs a key or leaves
//! the computer.

use super::{PeerError, PeerTransport};
use crate::config::{LocalSpeechModel, VoiceMessageModel, VoiceMessageOrder};
use crate::service::engine_availability::UnavailableReason;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_engines::{
    engine::{
        CancelError, CancelSlot, ClassifiedOutcome, Engine, EngineFailure, EngineReport,
        EngineRequest,
    },
    rows::EngineKey,
};
use cortexkit_role_media::{
    bias::Bias,
    describe::{check_describe, Describe, Engine as EngineFacts, Group, Kind},
    errors::{Failure, Refusal, RefusalClass},
    jobs::{JobInput, JobOutput, JobStatus, SubmitAnswer, SubmitRequest, TranscribeInput},
    objects::{
        MediaValue, UploadAppendAnswer, UploadAppendRequest, UploadBeginAnswer, UploadBeginRequest,
        UploadCommitRequest,
    },
    wire::read_reply,
    CHUNK_MAX,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{watch, Notify},
    time::{sleep, timeout, Instant},
};

mod repair;

/// The provider that the media contract gives every engine on the computer itself.
pub(crate) const PROVIDER: &str = "local";
/// A changed model is signalled at once. Asking this often as well also finds a change
/// whose signal was lost.
const LOOK_EVERY: Duration = Duration::from_secs(60);
/// The Local AI Engine restarts within seconds. Its models stay listed meanwhile, so
/// that apps don't switch to an online engine and back.
const KEEP_UNANSWERED: Duration = Duration::from_secs(5 * 60);
/// The most seconds that a model may need for a minute of sound to be preferred. A long
/// recording takes up to twice as long per minute.
const FAST_ENOUGH_S: f64 = 15.0;
/// How long a job is tried again after a temporary refusal, such as too little graphics
/// memory, before it is given up.
const KEEP_TRYING: Duration = Duration::from_secs(60);
/// The wait before the next try if a temporary refusal doesn't say how long to wait.
const RETRY: Duration = Duration::from_secs(1);
/// Someone waits for a voice message, which mostly takes less than a second, and a question
/// costs the Local AI Engine next to nothing.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
/// A job that takes longer than this is a long recording. It is asked about less often.
const EAGER_FOR: Duration = Duration::from_secs(2);
const LONGEST_PAUSE: Duration = Duration::from_secs(2);
/// The Local AI Engine answers before it loads the model, so this only ends a call that
/// nobody answers.
const PREPARE_BOUND: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Absent,
    /// Installed, but not running or still starting.
    Stopped,
    Running,
}

#[async_trait]
pub trait LocalSpeechPeer: PeerTransport {
    async fn presence(&self) -> Result<Presence, PeerError>;

    /// Signals whenever a module of this computer came, went or changed. Never returns.
    async fn watch(&self, changed: &Notify);
}

#[derive(Clone, PartialEq)]
enum Found {
    Ready {
        facts: Box<EngineFacts>,
        /// Measured by the Local AI Engine on this computer. Older versions don't say.
        seconds_per_minute: Option<f64>,
    },
    Missing(UnavailableReason),
}

#[derive(Default)]
struct State {
    settings: Option<VoiceMessageModel>,
    /// Empty if the Local AI Engine isn't there or has been silent for too long.
    models: Vec<(LocalSpeechModel, Found)>,
    heard_at: Option<Instant>,
    /// The Local AI Engine is installed, but has given no answer that still counts.
    silent: bool,
    absent: bool,
}

impl State {
    fn found(&self, model: LocalSpeechModel) -> Option<&Found> {
        self.models
            .iter()
            .find_map(|(known, found)| (*known == model).then_some(found))
    }

    fn seconds_per_minute(&self, model: LocalSpeechModel) -> Option<f64> {
        match self.found(model)? {
            Found::Ready {
                seconds_per_minute, ..
            } => *seconds_per_minute,
            Found::Missing(_) => None,
        }
    }

    fn fast_enough(&self, model: LocalSpeechModel) -> bool {
        self.seconds_per_minute(model)
            .is_some_and(|seconds| seconds <= FAST_ENOUGH_S)
    }
}

/// What this computer offers for transcription under the present settings.
#[derive(Default)]
pub struct Offer {
    pub(crate) model: VoiceMessageModel,
    pub engines: Vec<EngineFacts>,
    /// The models that a voice message should go to first, the best one first.
    pub preferred: Vec<String>,
    /// The chosen model and why it isn't offered, if somebody may miss it.
    pub missing: Option<(String, &'static str)>,
    /// What is installed, including models the current choice doesn't declare.
    pub(crate) models: Vec<(LocalSpeechModel, Option<UnavailableReason>)>,
    pub(crate) automatic: Option<LocalSpeechModel>,
}

pub struct LocalSpeech {
    peer: Arc<dyn LocalSpeechPeer>,
    state: Mutex<State>,
    look: Notify,
    changed: watch::Sender<()>,
}

impl LocalSpeech {
    pub fn new(peer: Arc<dyn LocalSpeechPeer>) -> Self {
        Self {
            peer,
            state: Mutex::default(),
            look: Notify::new(),
            changed: watch::Sender::new(()),
        }
    }

    /// Nothing is offered before the settings are known.
    pub fn configure(&self, settings: VoiceMessageModel) {
        let before = self.state.lock().unwrap().settings.replace(settings);
        if before != Some(settings) {
            self.changed.send_replace(());
        }
    }

    pub(crate) fn order(&self) -> Option<VoiceMessageOrder> {
        self.state
            .lock()
            .unwrap()
            .settings
            .map(|settings| match settings {
                VoiceMessageModel::Online(_) | VoiceMessageModel::LegacyOnlineFirst(_) => {
                    VoiceMessageOrder::OnlineFirst
                }
                _ => VoiceMessageOrder::LocalFirst,
            })
    }

    pub(crate) fn look_again(&self) {
        self.look.notify_one();
    }

    /// Marks each time the offer may have changed.
    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    pub fn offer(&self) -> Offer {
        let state = self.state.lock().unwrap();
        let automatic_model = LocalSpeechModel::Qwen3Asr;
        let mut offer = Offer {
            models: LocalSpeechModel::ALL
                .into_iter()
                .map(|model| {
                    let reason = match state.found(model) {
                        Some(Found::Ready { .. }) => None,
                        Some(Found::Missing(reason)) => Some(*reason),
                        None if state.absent => Some(UnavailableReason::NotInstalled),
                        None => Some(UnavailableReason::NoAnswer),
                    };
                    (model, reason)
                })
                .collect(),
            automatic: state
                .fast_enough(automatic_model)
                .then_some(automatic_model),
            ..Offer::default()
        };
        let Some(settings) = state.settings else {
            return offer;
        };
        offer.model = settings;
        let (first, local_first, picked_local) = match settings {
            VoiceMessageModel::Automatic => (automatic_model, true, false),
            VoiceMessageModel::Local(model) => (model, true, true),
            VoiceMessageModel::Online(_) => (LocalSpeechModel::Qwen3Asr, false, false),
            VoiceMessageModel::LegacyOnlineFirst(model) => (model, false, false),
        };
        // Parakeet writes nonsense for a language it doesn't know, so it is only used
        // if a person chose it. Qwen3-ASR notices that, so it always stands by.
        let mut models = vec![first];
        if first != LocalSpeechModel::Qwen3Asr {
            models.push(LocalSpeechModel::Qwen3Asr);
        }
        for model in models {
            let Some(Found::Ready { facts, .. }) = state.found(model) else {
                continue;
            };
            offer.engines.push((**facts).clone());
            // A speed measurement should not overrule the model a person picked.
            if local_first && (state.fast_enough(model) || picked_local && model == first) {
                offer.preferred.push(model.id().into());
            }
        }
        if local_first {
            let reason = match state.found(first) {
                Some(Found::Missing(reason)) => Some(*reason),
                Some(Found::Ready { .. }) => None,
                None if picked_local && state.absent => Some(UnavailableReason::NotInstalled),
                None if picked_local => Some(UnavailableReason::NoAnswer),
                None => state.silent.then_some(UnavailableReason::NoAnswer),
            };
            offer.missing = reason.map(|reason| (first.route().into(), reason.text()));
        }
        offer
    }

    /// The model of this computer that the next recording will probably go to: the named
    /// one if it's installed, else the one that a voice message goes to first. `None` if
    /// that is an online one. With `only_local` no recording leaves this computer,
    /// whatever model was chosen.
    fn expected(&self, model: Option<&str>, only_local: bool) -> Option<String> {
        let offer = self.offer();
        if let Some(model) = model {
            let mut installed = offer.models.iter().filter(|(_, reason)| reason.is_none());
            return installed
                .find(|(known, _)| known.id() == model)
                .map(|(known, _)| known.id().into());
        }
        let stands_by = || offer.engines.first().map(|engine| engine.model.clone());
        let first = offer.preferred.first().cloned();
        first.or_else(|| only_local.then(stands_by).flatten())
    }

    /// Has the Local AI Engine load the model for a recording that has just started.
    /// Returns at once.
    pub(crate) fn prepare(&self, model: Option<&str>, only_local: bool) {
        let Some(model) = self.expected(model, only_local) else {
            return;
        };
        let peer = self.peer.clone();
        tokio::spawn(async move {
            let request = json!({"kind": Kind::Transcribe, "model": model});
            let outcome = match timeout(PREPARE_BOUND, peer.call("media.prepare", request)).await {
                Ok(Ok(_)) => "asked".to_owned(),
                // Among others an older Local AI Engine, which doesn't know the question.
                Ok(Err(PeerError::Refused(body))) => {
                    body["code"].as_str().unwrap_or("refused").to_owned()
                }
                Ok(Err(_)) | Err(_) => "no_answer".to_owned(),
            };
            tracing::info!(
                model,
                outcome,
                "getting the speech model ready for a recording"
            );
        });
    }

    /// Keeps the list of models current. Never returns.
    pub(crate) async fn run(&self) {
        let look = async {
            loop {
                self.refresh().await;
                tokio::select! {
                    () = self.look.notified() => {},
                    () = sleep(LOOK_EVERY) => {},
                }
            }
        };
        tokio::select! {
            () = look => {},
            () = self.peer.watch(&self.look) => {},
        }
    }

    /// Asks the Local AI Engine once which of its speech models can be used.
    pub async fn refresh(&self) {
        let presence = self.peer.presence().await;
        let models = match presence {
            Ok(Presence::Running) => self.models().await,
            _ => None,
        };
        let mut state = self.state.lock().unwrap();
        let before = (state.models.clone(), state.silent, state.absent);
        state.absent = matches!(presence, Ok(Presence::Absent));
        match models {
            Some(models) => {
                state.models = models;
                state.heard_at = Some(Instant::now());
                state.silent = false;
            }
            None => {
                let absent = state.absent;
                let recent = state
                    .heard_at
                    .is_some_and(|heard| heard.elapsed() < KEEP_UNANSWERED);
                if absent || !recent {
                    state.models.clear();
                    state.silent = !absent && presence.is_ok();
                }
            }
        }
        let changed = before != (state.models.clone(), state.silent, state.absent);
        drop(state);
        if changed {
            self.changed.send_replace(());
        }
    }

    async fn models(&self) -> Option<Vec<(LocalSpeechModel, Found)>> {
        let catalog: Value = ask(
            &*self.peer,
            "models.catalog",
            &json!({"task": Kind::Transcribe}),
        )
        .await
        .ok()?;
        let described: Describe = ask(&*self.peer, "role.describe", &json!({})).await.ok()?;
        let rows = catalog["models"].as_array()?;
        Some(
            LocalSpeechModel::ALL
                .into_iter()
                .map(|model| {
                    let row = rows.iter().find(|row| row["id"] == model.id());
                    let facts = described
                        .engines
                        .iter()
                        .find(|facts| facts.model == model.id() && usable(facts));
                    (model, found(row, facts))
                })
                .collect(),
        )
    }

    /// The adapters of all models that this module can use, whether they are installed
    /// or not: a job can still wait for a model that has just been removed.
    pub fn engines(self: &Arc<Self>) -> impl Iterator<Item = (EngineKey, Arc<dyn Engine>)> + '_ {
        LocalSpeechModel::ALL.into_iter().map(move |model| {
            let engine = LocalEngine {
                speech: self.clone(),
                model,
            };
            (
                (Kind::Transcribe, PROVIDER.into(), model.id().into()),
                Arc::new(engine) as Arc<dyn Engine>,
            )
        })
    }
}

/// Facts that the contract doesn't allow would have the daemon refuse the declaration
/// of all our engines.
fn usable(facts: &EngineFacts) -> bool {
    facts.kind == Kind::Transcribe
        && facts.local
        && facts.provider == PROVIDER
        && check_describe(
            &Describe::new(vec![Group::Jobs], vec![facts.clone()]).with_jobs_survive_restart(false),
        )
        .is_ok()
}

fn found(row: Option<&Value>, facts: Option<&EngineFacts>) -> Found {
    // The engine describes only models that can run on this computer.
    let (Some(row), Some(facts)) = (row, facts) else {
        return Found::Missing(UnavailableReason::CantRun);
    };
    if row["install_state"] != "installed" {
        return Found::Missing(UnavailableReason::NotInstalled);
    }
    // It runs a job on the first backend that works here.
    let backend = row["backends"]
        .as_array()
        .and_then(|backends| backends.iter().find(|backend| backend["runnable"] == true));
    if backend.is_some_and(|backend| backend["self_check"]["state"] == "failed") {
        return Found::Missing(UnavailableReason::CheckFailed);
    }
    Found::Ready {
        facts: Box::new(facts.clone()),
        seconds_per_minute: row["seconds_per_minute"].as_f64(),
    }
}

async fn ask<T: DeserializeOwned>(
    peer: &dyn LocalSpeechPeer,
    method: &str,
    params: &impl Serialize,
) -> Result<T, PeerError> {
    let params = serde_json::to_value(params).map_err(|_| PeerError::InvalidReply)?;
    let reply = peer.call(method, params).await?;
    read_reply(&reply).map_err(|_| PeerError::InvalidReply)
}

/// Why no engine of this computer can do a job now. After each of these an app can ask
/// for another engine.
enum Unavailable {
    ModelMissing,
    Busy,
    /// It isn't there or doesn't answer, which passes.
    Gone,
    /// It can't use this model, and says that trying again doesn't help.
    Broken,
}

fn unavailable(why: Unavailable) -> EngineFailure {
    use RefusalClass::{Permanent, Transient};
    let (reason, class, message) = match why {
        Unavailable::ModelMissing => (
            "model_not_installed",
            Permanent,
            "The speech model isn't installed on this computer any more.",
        ),
        Unavailable::Busy => (
            "local_engine_busy",
            Transient,
            "The Local AI Engine is busy or has too little graphics memory at the moment.",
        ),
        Unavailable::Gone => (
            "local_engine_unavailable",
            Transient,
            "The Local AI Engine isn't running or doesn't answer.",
        ),
        Unavailable::Broken => (
            "local_engine_unavailable",
            Permanent,
            "The Local AI Engine can't use this speech model on this computer.",
        ),
    };
    let mut failure = Failure::new("engine_unavailable".into(), class.clone(), message.into())
        .with_detail([("reason".into(), reason.into())].into());
    if class == Transient {
        failure.retry_after_ms = Some(5_000);
    }
    EngineFailure::Passthrough(failure)
}

/// Why a try brought no result.
enum Trouble {
    Over(Box<EngineFailure>),
    /// Worth another try after this long.
    Passing(Duration),
    /// The Local AI Engine has the recording no longer. It needs it again.
    Forgotten,
    /// No answer, or none that makes sense. That says nothing about the job.
    Lost,
}

impl From<PeerError> for Trouble {
    fn from(error: PeerError) -> Self {
        match error {
            PeerError::Refused(body) => refused(&body),
            PeerError::Unavailable | PeerError::InvalidReply => Self::Lost,
        }
    }
}

/// Reads a refusal of a call, or the failure of a job. The first keeps its class and its
/// wait in `detail`, the second beside it.
fn refused(body: &Value) -> Trouble {
    let detail = &body["detail"];
    let either = |name: &str| body.get(name).or_else(|| detail.get(name));
    let code = body["code"].as_str().unwrap_or_default();
    let permanent = |message: &str, detail: BTreeMap<String, String>| {
        let mut failure = Failure::new(code.into(), RefusalClass::Permanent, message.into());
        failure.detail = (!detail.is_empty()).then_some(detail);
        Trouble::Over(Box::new(EngineFailure::Passthrough(failure)))
    };
    // A failure takes only short texts.
    let texts = |wanted: &[&str]| -> BTreeMap<String, String> {
        wanted
            .iter()
            .filter_map(|name| Some(((*name).to_owned(), detail[*name].as_str()?.to_owned())))
            .filter(|(_, text)| text.chars().count() <= 256)
            .collect()
    };
    match code {
        "language_not_supported" => permanent(
            "The speech model doesn't know the language of this recording.",
            texts(&["language"]),
        ),
        "model_not_installed" => Trouble::Over(Box::new(unavailable(Unavailable::ModelMissing))),
        "unknown_upload" | "upload_gone" | "unknown_object" | "object_mismatch" => {
            Trouble::Forgotten
        }
        "unknown_job" => Trouble::Passing(RETRY),
        "engine_empty_result" | "decode_limit_reached" => {
            Trouble::Over(Box::new(EngineFailure::Classified {
                outcome: ClassifiedOutcome::EmptyResult,
                message: String::new(),
                provider_code: None,
                retry_after_ms: None,
            }))
        }
        "input_too_large" | "invalid_params" | "unsupported"
            if detail["field"]
                .as_str()
                .is_some_and(|field| field.starts_with("input") || field.starts_with("audio")) =>
        {
            permanent(
                "The speech model on this computer can't take this recording.",
                texts(&["field", "limit"]),
            )
        }
        _ => match either("class").and_then(Value::as_str) {
            Some("transient") => Trouble::Passing(
                either("retry_after_ms")
                    .and_then(Value::as_u64)
                    .map_or(RETRY, |ms| Duration::from_millis(ms).max(RETRY)),
            ),
            Some(_) => Trouble::Over(Box::new(unavailable(Unavailable::Broken))),
            // Every answer of the engine has a class, so this one is the daemon's: the
            // module doesn't run.
            None => Trouble::Lost,
        },
    }
}

struct LocalEngine {
    speech: Arc<LocalSpeech>,
    model: LocalSpeechModel,
}

#[async_trait]
impl Engine for LocalEngine {
    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        let recording = Duration::from_millis(request.decoded_duration_ms);
        let usual = Duration::from_secs(60) + 5 * recording;
        let state = self.speech.state.lock().unwrap();
        let measured = state.seconds_per_minute(self.model).and_then(|seconds| {
            Duration::try_from_secs_f64(5.0 * seconds * recording.as_secs_f64() / 60.0).ok()
        });
        Some(measured.map_or(usual, |measured| usual.max(measured)))
    }

    fn timed_out(&self) -> Option<EngineFailure> {
        Some(unavailable(Unavailable::Busy))
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let duration = request.decoded_duration_ms;
        let outcome = self.transcribe(request, cancel).await;
        if outcome.is_err() {
            // The list may be wrong about this model.
            self.speech.look_again();
        }
        Ok(EngineReport::new(outcome, None, None, duration))
    }
}

impl LocalEngine {
    async fn transcribe(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<JobOutput, EngineFailure> {
        let JobInput::Transcribe(input) = request.request.input else {
            return Err(unavailable(Unavailable::Broken));
        };
        // A call to a module that isn't running would wait for it, and meanwhile an app
        // could have the text from another engine.
        if !matches!(self.speech.peer.presence().await, Ok(Presence::Running)) {
            return Err(unavailable(Unavailable::Gone));
        }
        let repair_names = (self.model == LocalSpeechModel::Parakeet)
            .then_some(input.bias)
            .flatten();
        let audio = MediaValue::new(
            input.audio.mime,
            request.media.len() as u64,
            input.audio.sha256,
        );
        let mut wanted = TranscribeInput::new(audio);
        wanted.language = input.language;
        wanted.words = input.words;
        // A model that takes no names refuses even an empty list of them.
        wanted.bias = (!request.terms.is_empty()).then(|| Bias::new(request.terms));
        let mut job = Job {
            peer: self.speech.peer.clone(),
            model: self.model,
            media: request.media,
            input: wanted,
        };
        let mut first_refusal = None;
        loop {
            let wait = match job.run(cancel).await {
                Ok(mut output) => {
                    if let (Some(bias), JobOutput::Transcribe(result)) =
                        (&repair_names, &mut output)
                    {
                        if let std::borrow::Cow::Owned(text) = repair::repair(
                            &result.text,
                            bias.terms.iter().map(|term| term.text.as_str()),
                        ) {
                            // Word timings describe what the recognizer heard. A repaired
                            // spelling can span a different number of display words.
                            result.text = text;
                        }
                    }
                    return Ok(output);
                }
                Err(Trouble::Over(failure)) => return Err(*failure),
                Err(Trouble::Lost) => return Err(unavailable(Unavailable::Gone)),
                Err(Trouble::Passing(wait)) => wait,
                Err(Trouble::Forgotten) => {
                    job.input.audio.object_id = None;
                    RETRY
                }
            };
            let refused = *first_refusal.get_or_insert_with(Instant::now);
            if refused.elapsed() + wait > KEEP_TRYING {
                return Err(unavailable(Unavailable::Busy));
            }
            sleep(wait).await;
        }
    }
}

struct Job {
    peer: Arc<dyn LocalSpeechPeer>,
    model: LocalSpeechModel,
    media: Vec<u8>,
    /// Names the uploaded recording as soon as the engine has it.
    input: TranscribeInput,
}

#[derive(Deserialize)]
struct Status {
    status: JobStatus,
    /// Kept as it came: its details can hold numbers, which `Failure` doesn't take.
    #[serde(default)]
    failure: Value,
}

impl Job {
    async fn ask<T: DeserializeOwned>(
        &self,
        method: &str,
        params: impl Serialize,
    ) -> Result<T, Trouble> {
        Ok(ask(&*self.peer, method, &params).await?)
    }

    /// For a question about a job, which can be repeated: one lost answer doesn't tell
    /// that the job is lost.
    async fn ask_twice<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<T, Trouble> {
        match self.ask(method, params).await {
            Err(Trouble::Lost) => {
                sleep(LONGEST_PAUSE).await;
                self.ask(method, params).await
            }
            answer => answer,
        }
    }

    async fn run(&mut self, cancel: &CancelSlot) -> Result<JobOutput, Trouble> {
        if self.input.audio.object_id.is_none() {
            self.input.audio.object_id = Some(self.upload().await?);
        }
        let mut input = self.input.clone();
        // An older Local AI Engine refuses the entire job on an unknown member.
        // Check before submit rather than trusting facts from before a restart.
        if input.words.is_some()
            && !ask::<Describe>(&*self.peer, "role.describe", &json!({}))
                .await
                .is_ok_and(|facts| facts.groups.contains(&Group::WordTimes))
        {
            input.words = None;
        }
        // The caller's own id isn't unique here: two callers can use the same one.
        let submit = SubmitRequest::new(
            uuid::Uuid::new_v4().to_string(),
            Kind::Transcribe,
            JobInput::Transcribe(input),
            self.model.id().into(),
        );
        let accepted: SubmitAnswer = self.ask("media.submit", submit).await?;
        let job = json!({"job_id": accepted.job_id});
        cancel.register({
            let (peer, job) = (self.peer.clone(), job.clone());
            async move {
                match peer.call("media.cancel", job).await {
                    Ok(_) => Ok(()),
                    Err(PeerError::Refused(_)) => Err(CancelError::Refused),
                    Err(_) => Err(CancelError::Unavailable(None)),
                }
            }
        });
        let output = self.follow(&job).await;
        if !matches!(output, Err(Trouble::Lost)) {
            // The job is over, so there is nothing left to cancel.
            cancel.take();
        }
        output
    }

    async fn upload(&self) -> Result<String, Trouble> {
        let audio = &self.input.audio;
        let begin = UploadBeginRequest::new(audio.mime.clone(), audio.bytes, audio.sha256.clone());
        let UploadBeginAnswer { upload_id, .. } = self.ask("media.upload_begin", begin).await?;
        let mut sent = 0;
        // Encoded for the wire, a piece of this size still fits into one frame.
        for piece in self.media.chunks(CHUNK_MAX as usize) {
            let append = UploadAppendRequest::new(upload_id.clone(), sent, STANDARD.encode(piece));
            let answer: UploadAppendAnswer = self.ask("media.upload_append", append).await?;
            sent += piece.len() as u64;
            if answer.received != sent {
                return Err(Trouble::Lost);
            }
        }
        let commit = UploadCommitRequest::new(upload_id.clone());
        let _: Value = self.ask("media.upload_commit", commit).await?;
        Ok(upload_id)
    }

    async fn follow(&self, job: &Value) -> Result<JobOutput, Trouble> {
        let since = Instant::now();
        let mut pause = FIRST_PAUSE;
        loop {
            sleep(pause).await;
            if since.elapsed() >= EAGER_FOR {
                pause = (pause * 3 / 2).min(LONGEST_PAUSE);
            }
            let answer: Status = self.ask_twice("media.status", job).await?;
            match answer.status {
                JobStatus::Queued | JobStatus::Running => {}
                JobStatus::Done => break,
                JobStatus::Failed => return Err(refused(&answer.failure)),
                // Somebody ended it there. It was not this module.
                _ => return Err(Trouble::Passing(RETRY)),
            }
        }
        let output: JobOutput = self.ask_twice("media.result", job).await?;
        match output {
            JobOutput::Transcribe(_) => Ok(output),
            _ => Err(Trouble::Lost),
        }
    }
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;
