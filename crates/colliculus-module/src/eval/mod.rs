//! Operator-only reference evaluation through the admitted, accounted job lane.

mod scoring;
#[cfg(all(test, feature = "test-fakes"))]
mod tests;

use crate::peers::RoutingPeer;
use colliculus_core::{
    clock::Clock,
    jobs::{read_result, EvaluationSubmission, JobOrigin, JobService},
    objects::{ObjectService, UploadAppendHead},
};
use cortexkit_role_media::{
    bias::{Bias, BiasTerm},
    describe::{Engine, Kind},
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, StatusRequest, TranscribeInput},
    objects::{MediaValue, UploadBeginRequest, UploadCommitRequest},
    CHUNK_MAX,
};
use cortexkit_role_routing::engine_measurements::{
    EngineEvalRequest, EngineIdentity, EvaluationSet,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::JoinHandle;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StartRequest {
    pub set_dir: PathBuf,
    pub output: PathBuf,
    #[serde(default)]
    pub bias: bool,
    pub publish_as: Option<String>,
}

struct RunOptions {
    bias: Option<Bias>,
    publish_as: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StatusRequestEval {
    pub run_id: String,
}

#[derive(Clone, Serialize)]
pub(crate) struct EngineScore {
    provider: String,
    model: String,
    wer: f64,
    /// Clips the engine answered without a transcript; each scores as empty.
    clips_without_text: usize,
    engine_eval_accepted: bool,
}

#[derive(Clone, Serialize)]
pub(crate) struct Status {
    pub run_id: String,
    pub state: String,
    pub clips_done: usize,
    pub clips_total: usize,
    pub engines: Vec<EngineScore>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Default)]
struct State {
    last: Option<Status>,
    task: Option<JoinHandle<()>>,
    stopping: bool,
}

#[derive(Default)]
pub(crate) struct Evaluator(Arc<Mutex<State>>);

pub(crate) struct Services {
    pub objects: Arc<dyn ObjectService>,
    pub jobs: Arc<dyn JobService>,
    pub routing: Arc<dyn RoutingPeer>,
    pub clock: Arc<dyn Clock>,
    pub engines: Vec<Engine>,
}

pub(crate) fn refusal(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        "operator evaluation request refused".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

impl Evaluator {
    pub fn start(
        &self,
        principal: &str,
        request: StartRequest,
        services: Services,
    ) -> Result<String, Refusal> {
        let mut state = self.0.lock().unwrap();
        if state.stopping {
            return Err(refusal("not_ready"));
        }
        if state
            .last
            .as_ref()
            .is_some_and(|status| status.state == "running")
        {
            return Err(refusal("eval_running"));
        }
        if request.bias && request.publish_as.is_some() {
            return Err(refusal("eval_invalid_params"));
        }
        // Without the names both runs of the comparison would be the same, and paid for.
        if request.bias && !services.jobs.allows_names(&Kind::Transcribe) {
            return Err(refusal("eval_names_not_allowed"));
        }
        let options = RunOptions {
            bias: if request.bias {
                Some(read_bias(&request.set_dir)?)
            } else {
                None
            },
            publish_as: request.publish_as,
        };
        let phrases = scoring::phrases(
            &std::fs::read_to_string(request.set_dir.join("phrases.tsv"))
                .map_err(|_| refusal("eval_invalid_set"))?,
        )
        .map_err(|_| refusal("eval_invalid_set"))?;
        let clips = clips(&request.set_dir, &phrases).map_err(|_| refusal("eval_invalid_set"))?;
        if services.engines.is_empty()
            || services
                .engines
                .iter()
                .any(|engine| engine.local || engine.kind != Kind::Transcribe)
        {
            return Err(refusal("eval_unsupported_engine"));
        }
        let mut output = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(request.output)
            .map_err(|_| refusal("eval_invalid_output"))?;
        writeln!(output, "model\tbias\tphrase\tvoice\ttext")
            .map_err(|_| refusal("eval_output_failed"))?;
        let run_id = uuid::Uuid::new_v4().to_string();
        state.last = Some(Status {
            run_id: run_id.clone(),
            state: "running".into(),
            clips_done: 0,
            clips_total: clips.len() * services.engines.len(),
            engines: vec![],
            reason: None,
        });
        let shared = self.0.clone();
        let principal = principal.to_owned();
        // The owner retains the handle and joins cancellation before jobs shut
        // down, so no evaluation can submit work into a replacement instance.
        state.task = Some(tokio::spawn(async move {
            let result = evaluate(
                &principal,
                &services,
                &phrases,
                &clips,
                &mut output,
                &shared,
                &options,
            )
            .await;
            let mut state = shared.lock().unwrap();
            let status = state.last.as_mut().unwrap();
            match result {
                Ok(engines) => {
                    status.state = "done".into();
                    status.engines = engines;
                }
                Err(reason) => {
                    status.state = "failed".into();
                    status.reason = Some(reason);
                }
            }
        }));
        Ok(run_id)
    }

    pub fn status(&self, run_id: &str) -> Result<Status, Refusal> {
        self.0
            .lock()
            .unwrap()
            .last
            .as_ref()
            .filter(|status| status.run_id == run_id)
            .cloned()
            .ok_or_else(|| refusal("unknown_eval"))
    }

    pub async fn shutdown(&self) {
        let task = {
            let mut state = self.0.lock().unwrap();
            state.stopping = true;
            if let Some(status) = state
                .last
                .as_mut()
                .filter(|status| status.state == "running")
            {
                status.state = "failed".into();
                status.reason = Some("module_stopped".into());
            }
            state.task.take()
        };
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

struct Clip {
    path: PathBuf,
    phrase: String,
    voice: String,
}

fn read_bias(set: &Path) -> Result<Bias, Refusal> {
    let contents =
        std::fs::read_to_string(set.join("bias.txt")).map_err(|_| refusal("eval_invalid_set"))?;
    let line = contents.trim();
    if line.lines().count() != 1 {
        return Err(refusal("eval_invalid_set"));
    }
    let terms: Vec<_> = line
        .split(',')
        .map(str::trim)
        .filter(|term| !term.is_empty())
        .map(|term| BiasTerm::new(term.to_owned(), 1.0))
        .collect();
    if terms.is_empty() {
        return Err(refusal("eval_invalid_set"));
    }
    Ok(Bias::new(terms))
}

fn clips(set: &Path, phrases: &BTreeMap<String, String>) -> Result<Vec<Clip>, String> {
    let mut clips = Vec::new();
    for entry in
        std::fs::read_dir(set.join("audio")).map_err(|_| "reference audio directory unavailable")?
    {
        let path = entry
            .map_err(|_| "cannot read reference audio entry")?
            .path();
        if path.extension().and_then(|s| s.to_str()) != Some("wav") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or("invalid clip filename")?;
        let (phrase, voice) = stem.split_once('-').ok_or("expected phrase-voice.wav")?;
        if !phrases.contains_key(phrase) || voice.is_empty() || voice.contains(['\t', '\n', '\r']) {
            return Err("clip has an unknown phrase or invalid voice".into());
        }
        clips.push(Clip {
            phrase: phrase.into(),
            voice: voice.into(),
            path,
        });
    }
    clips.sort_by(|a, b| a.path.cmp(&b.path));
    if clips.is_empty()
        || phrases
            .keys()
            .any(|phrase| !clips.iter().any(|clip| &clip.phrase == phrase))
    {
        return Err("reference set is empty or missing audio for a phrase".into());
    }
    Ok(clips)
}

async fn store_clip(
    objects: &dyn ObjectService,
    principal: &str,
    bytes: &[u8],
) -> Result<MediaValue, String> {
    let hash = format!("{:x}", Sha256::digest(bytes));
    let upload = objects
        .upload_begin(
            principal,
            UploadBeginRequest::new("audio/wav".into(), bytes.len() as u64, hash.clone()),
        )
        .await
        .map_err(|error| error.code)?;
    for (index, chunk) in bytes.chunks(CHUNK_MAX as usize).enumerate() {
        objects
            .upload_append_framed(
                principal,
                UploadAppendHead {
                    upload_id: upload.upload_id.clone(),
                    offset: index as u64 * CHUNK_MAX,
                },
                chunk,
            )
            .await
            .map_err(|error| error.code)?;
    }
    objects
        .upload_commit(
            principal,
            UploadCommitRequest::new(upload.upload_id.clone()),
        )
        .await
        .map_err(|error| error.code)?;
    Ok(
        MediaValue::new("audio/wav".into(), bytes.len() as u64, hash)
            .with_object_id(upload.upload_id),
    )
}

async fn transcript(
    principal: &str,
    services: &Services,
    engine: &Engine,
    media: MediaValue,
    bias: Option<&Bias>,
) -> Result<String, String> {
    let mut input = TranscribeInput::new(media).with_language("en".into());
    input.bias = bias.cloned();
    let job = services
        .jobs
        .submit_evaluation(
            principal,
            EvaluationSubmission {
                input,
                provider: engine.provider.clone(),
                model: engine.model.clone(),
                origin: JobOrigin::OperatorEval,
            },
        )
        .await
        .map_err(|error| {
            // Routing's own code says why (a held key, no route, a lapsed
            // decision), so a failed run names it instead of only the class.
            match error
                .detail
                .members
                .get("routing_code")
                .and_then(|code| code.as_str())
            {
                Some(routing) => format!("{}:{routing}", error.code),
                None => error.code,
            }
        })?;
    loop {
        services.jobs.settle().await.map_err(|error| error.code)?;
        let status = services
            .jobs
            .status(principal, StatusRequest::new(job.job_id.clone()))
            .await
            .map_err(|error| error.code)?;
        match status.status.as_str() {
            "done" => {
                let output = read_result(
                    services.jobs.as_ref(),
                    services.objects.as_ref(),
                    principal,
                    job.job_id,
                    &Kind::Transcribe,
                )
                .await
                .map_err(|error| error.code)?;
                return match output {
                    JobOutput::Transcribe(output) => Ok(output.text),
                    _ => Err("eval_unexpected_output".into()),
                };
            }
            "failed" => {
                return Err(status
                    .failure
                    .map_or_else(|| "eval_job_failed".into(), |error| error.code))
            }
            "cancelled" => return Err("eval_job_cancelled".into()),
            _ => tokio::time::sleep(JOB_POLL).await,
        }
    }
}

/// How often a running evaluation job's status is read again.
#[cfg(not(test))]
const JOB_POLL: Duration = Duration::from_millis(250);
#[cfg(test)]
const JOB_POLL: Duration = Duration::from_millis(10);

/// How a clip refused for a vendor rate limit is retried: wait, then run it
/// again, giving up after this many attempts (about four minutes in all).
const RATE_LIMIT_ATTEMPTS: u32 = 8;
#[cfg(not(test))]
const RATE_LIMIT_WAIT: Duration = Duration::from_secs(30);
#[cfg(test)]
const RATE_LIMIT_WAIT: Duration = Duration::from_millis(10);

async fn evaluate(
    principal: &str,
    services: &Services,
    phrases: &BTreeMap<String, String>,
    clips: &[Clip],
    output: &mut File,
    shared: &Mutex<State>,
    options: &RunOptions,
) -> Result<Vec<EngineScore>, String> {
    let mut scores = Vec::new();
    for engine in &services.engines {
        let (mut errors, mut words) = (0usize, 0usize);
        let mut without_text = 0usize;
        for clip in clips {
            let bytes = std::fs::read(&clip.path).map_err(|_| "eval_audio_unavailable")?;
            let media = store_clip(services.objects.as_ref(), principal, &bytes).await?;
            // Exactly one admitted job is awaited at a time. The internal origin
            // keeps reference work out of the lane reserved for phone requests.
            let mut attempt = 0;
            let result = loop {
                attempt += 1;
                match transcript(
                    principal,
                    services,
                    engine,
                    media.clone(),
                    options.bias.as_ref(),
                )
                .await
                {
                    // A vendor's per-minute limit (and routing's hold on the key
                    // that follows it) says nothing about the engine's accuracy,
                    // and preview models allow only a few requests a minute. So
                    // the clip waits and runs again, a bounded number of times,
                    // instead of ending the whole run.
                    Err(code)
                        if (code == "vendor_rate_limited"
                            || code.starts_with("routing_refused"))
                            && attempt < RATE_LIMIT_ATTEMPTS =>
                    {
                        tokio::time::sleep(RATE_LIMIT_WAIT).await;
                    }
                    result => break result,
                }
            };
            let text = match result {
                Ok(text) => text,
                // The engine answered but gave no transcript for this clip (a
                // vendor refusal or an empty result). That is the engine's
                // real accuracy on the clip, so it scores as an empty
                // transcript instead of ending the run; anything else (an
                // admission, key or transport failure) still ends it.
                Err(code) if code == "vendor_refused" || code == "engine_empty_result" => {
                    without_text += 1;
                    String::new()
                }
                Err(code) => return Err(code),
            };
            let (e, n) = scoring::wer(&phrases[&clip.phrase], &text);
            errors += e;
            words += n;
            writeln!(
                output,
                "{}\t{}\t{}\t{}\t{}",
                engine.model,
                if options.bias.is_some() { "on" } else { "off" },
                clip.phrase,
                clip.voice,
                text.replace(['\t', '\n', '\r'], " ")
            )
            .map_err(|_| "eval_output_failed")?;
            output.flush().map_err(|_| "eval_output_failed")?;
            shared.lock().unwrap().last.as_mut().unwrap().clips_done += 1;
        }
        // Insertions can make WER exceed one. Refuse rather than silently clamp
        // a value that no longer equals the documented 1 - WER routing score.
        if words == 0 || errors > words {
            return Err("eval_score_out_of_range".into());
        }
        scores.push(EngineScore {
            provider: engine.provider.clone(),
            model: engine.model.clone(),
            wer: errors as f64 / words as f64,
            clips_without_text: without_text,
            engine_eval_accepted: false,
        });
    }
    // A failed clip must publish no scores, including for earlier engines.
    let Some(set_id) = &options.publish_as else {
        return Ok(scores);
    };
    let measured_at_ms = services.clock.now_ms();
    for score in &mut scores {
        let evaluation = EngineEvalRequest::new(
            Kind::Transcribe,
            EngineIdentity::new(&score.provider, &score.model),
            "wer",
            1.0 - score.wer,
            EvaluationSet::new(set_id, clips.len() as u64),
            measured_at_ms,
        );
        score.engine_eval_accepted = matches!(
            tokio::time::timeout(
                Duration::from_secs(5),
                services.routing.engine_eval(evaluation)
            )
            .await,
            Ok(Ok(_))
        );
    }
    Ok(scores)
}
