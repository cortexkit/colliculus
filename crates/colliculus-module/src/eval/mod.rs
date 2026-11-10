//! Opt-in, operator-run reference evaluation. No live work runs from tests.

mod scoring;

use crate::{
    config::Config,
    peers::{RoutingClient, RoutingPeer},
    service::{launch_call_options, RoutingTransport},
    vault::{ScopedVault, VaultService},
};
use async_trait::async_trait;
use colliculus_core::clock::{Clock, SystemClock};
use colliculus_engines::{
    engine::{Engine, EngineCredential, EngineRequest},
    gemini::Gemini,
    openai::OpenAi,
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{JobOutput, SubmitRequest},
};
use cortexkit_role_routing::engine_measurements::{
    EngineEvalRequest, EngineIdentity, EvaluationSet,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use subc_client_rs::{
    consumer::{ConsumerOptions, SubcConsumer},
    BindDecision, HandlerOutcome, ModuleHandler, ModuleStopHandle, RequestCtx, RouteBindRequest,
    ServeOptions,
};

const SET_ID: &str = "speech-bias-v1-synthetic";

struct Options {
    set: PathBuf,
    output: PathBuf,
    subc: PathBuf,
    credentials: BTreeMap<String, String>,
}

impl Options {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut set = PathBuf::from(".cortexkit/internal-docs/research/speech-bias-v1");
        let mut output = None;
        let mut subc = None;
        let mut credentials = BTreeMap::new();
        let mut args = args;
        while let Some(arg) = args.next() {
            let (flag, value) = match arg.split_once('=') {
                Some((flag, value)) => (flag.to_owned(), value.to_owned()),
                None => (arg, args.next().ok_or("every eval flag requires a value")?),
            };
            match flag.as_str() {
                "--set" => set = value.into(),
                "--output" => output = Some(PathBuf::from(value)),
                "--subc" => subc = Some(PathBuf::from(value)),
                "--credential" => {
                    let (provider, id) = value
                        .split_once('=')
                        .ok_or("expected --credential provider=credential-id (not a key)")?;
                    if provider.is_empty()
                        || id.is_empty()
                        || credentials.insert(provider.into(), id.into()).is_some()
                    {
                        return Err("empty or duplicate credential mapping".into());
                    }
                }
                _ => return Err("unknown eval flag; see src/eval/README.md".into()),
            }
        }
        Ok(Self {
            set,
            output: output.ok_or("--output is required (a new TSV file)")?,
            subc: subc.ok_or("--subc is required")?,
            credentials,
        })
    }
}

struct Clip {
    path: PathBuf,
    phrase: String,
    voice: String,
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

struct EvalOnly(Arc<tokio::sync::Notify>);

#[async_trait]
impl ModuleHandler for EvalOnly {
    async fn on_hello_ack(&self, _ack: &subc_protocol::ModuleHelloAckBody) {
        self.0.notify_one();
    }
    async fn handle(&self, _ctx: RequestCtx, _body: Vec<u8>) -> HandlerOutcome {
        HandlerOutcome::ErrorWithDetail {
            code: "not_ready".into(),
            message: "reference evaluation in progress".into(),
            detail: json!({}),
        }
    }
    async fn on_bind(&self, _req: &RouteBindRequest) -> BindDecision {
        // Keep the engine declaration registered under the verified module
        // identity while rejecting production jobs during reference evaluation.
        BindDecision::reject("not_ready", "reference evaluation in progress")
    }
}

/// Run only under a supervised colliculus launch, which supplies the nonce pipe.
pub async fn run() -> Result<(), String> {
    if std::env::args().nth(1).as_deref() == Some("--manifest") {
        println!(
            "{}",
            serde_json::to_string(&crate::service::manifest().map_err(|_| "manifest unavailable")?)
                .map_err(|_| "manifest encoding failed")?
        );
        return Ok(());
    }
    let options = Options::parse(std::env::args().skip(1))?;
    let config = Config::load().map_err(|_| "module configuration unavailable")?;
    let phrases = scoring::phrases(
        &std::fs::read_to_string(options.set.join("phrases.tsv"))
            .map_err(|_| "phrases.tsv unavailable")?,
    )?;
    let clips = clips(&options.set, &phrases)?;
    let call_options = launch_call_options()
        .map_err(|_| "requires a supervised colliculus launch identity; see README")?;
    if std::env::var("SUBC_MODULE_ID").as_deref() != Ok("colliculus") {
        return Err("evaluation must run as the engine-declaring colliculus module".into());
    }
    let consumer = Arc::new(
        SubcConsumer::connect(&options.subc, ConsumerOptions::default())
            .await
            .map_err(|_| "consumer connection unavailable")?,
    );
    let routing = RoutingClient::new(Arc::new(RoutingTransport::with_consumer(
        consumer.clone(),
        call_options.clone(),
    )));
    let vault = ScopedVault::with_consumer(consumer.clone(), call_options);
    let stop = ModuleStopHandle::new();
    let ready = Arc::new(tokio::sync::Notify::new());
    let serving = ServeOptions::default()
        .with_stop_handle(stop.clone())
        .serve(
            crate::service::manifest().map_err(|_| "manifest unavailable")?,
            EvalOnly(ready.clone()),
        );
    tokio::pin!(serving);
    let result = tokio::select! {
        biased;
        _ = &mut serving => Err("evaluation module connection ended".into()),
        result = async {
            ready.notified().await;
            evaluate(&options, &config, &phrases, &clips, &routing, &vault).await
        } => {
            stop.stop();
            let _ = serving.await;
            result
        },
    };
    consumer.close().await;
    result
}

async fn evaluate(
    options: &Options,
    config: &Config,
    phrases: &BTreeMap<String, String>,
    clips: &[Clip],
    routing: &dyn RoutingPeer,
    vault: &dyn VaultService,
) -> Result<(), String> {
    let describe = routing
        .role_describe()
        .await
        .map_err(|_| "routing discovery failed")?;
    if !describe
        .capabilities
        .iter()
        .any(|group| group == "engine_evals")
    {
        return Err("routing does not declare engine_evals".into());
    }
    let facts = crate::describe::engines();
    if facts
        .iter()
        .any(|fact| !options.credentials.contains_key(&fact.provider))
    {
        return Err("--credential is required for every declared provider".into());
    }
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&options.output)
        .map_err(|_| "cannot create new output TSV")?;
    writeln!(output, "model\tbias\tphrase\tvoice\ttext").map_err(|_| "cannot write output TSV")?;
    let mut evaluations = Vec::new();
    for fact in facts {
        if fact.kind != Kind::Transcribe || fact.local {
            return Err("all declared engines must be remote transcription adapters".into());
        }
        let timeout = Duration::from_secs(config.vendor_timeout_s);
        let adapter: Box<dyn Engine> = match fact.provider.as_str() {
            "openai" => Box::new(OpenAi::new("https://api.openai.com").with_timeout(timeout)),
            "google" => Box::new(
                Gemini::new("https://generativelanguage.googleapis.com").with_timeout(timeout),
            ),
            _ => return Err("no evaluation adapter for a declared provider".into()),
        };
        let (mut errors, mut words) = (0usize, 0usize);
        for clip in clips {
            let media = std::fs::read(&clip.path).map_err(|_| "cannot read audio clip")?;
            let request: SubmitRequest = serde_json::from_value(json!({
                "client_job_id":"reference-eval", "kind":"transcribe", "model":fact.model,
                "input":{"audio":{"mime":"audio/wav", "bytes":media.len(), "sha256":format!("{:x}", Sha256::digest(&media))}, "language":"en"}
            })).map_err(|_| "cannot construct adapter request")?;
            let credential = vault
                .get_scoped(&options.credentials[&fact.provider])
                .await
                .map_err(|_| "scoped credential unavailable")?;
            let mut request = EngineRequest {
                request,
                media,
                terms: vec![],
                credential: Some(EngineCredential::new(credential.expose().to_vec())),
                decoded_duration_ms: 0,
            };
            request.decoded_duration_ms = adapter
                .decoded_duration_ms(&request)
                .await
                .map_err(|_| "audio decode failed")?;
            let report = adapter
                .run(request)
                .await
                .map_err(|_| "adapter refused evaluation input")?;
            let text = match report.outcome {
                Ok(JobOutput::Transcribe(output)) => output.text,
                _ => {
                    return Err(
                        "engine failed reference transcription; no evaluations published".into(),
                    )
                }
            };
            let (e, n) = scoring::wer(&phrases[&clip.phrase], &text);
            errors += e;
            words += n;
            let tsv_text = text.replace(['\t', '\n', '\r'], " ");
            writeln!(
                output,
                "{}\toff\t{}\t{}\t{}",
                fact.model, clip.phrase, clip.voice, tsv_text
            )
            .map_err(|_| "cannot write output TSV")?;
            output.flush().map_err(|_| "cannot flush output TSV")?;
        }
        // WER may exceed one after insertions. Do not silently clamp it and
        // publish a score that no longer equals the documented 1 - WER.
        if words == 0 || errors > words {
            return Err("WER outside reportable score range; inspect output TSV".into());
        }
        evaluations.push(EngineEvalRequest::new(
            Kind::Transcribe,
            EngineIdentity::new(fact.provider, fact.model),
            "wer",
            1.0 - errors as f64 / words as f64,
            EvaluationSet::new(SET_ID, clips.len() as u64),
            0,
        ));
    }
    let measured_at_ms = SystemClock.now_ms();
    for mut evaluation in evaluations {
        evaluation.measured_at_ms = measured_at_ms;
        routing
            .engine_eval(evaluation.clone())
            .await
            .map_err(|_| "routing refused evaluation; rerun every engine")?;
        println!(
            "{} {}: score {:.6}, {} clips, set {}",
            evaluation.engine.provider,
            evaluation.engine.model,
            evaluation.score,
            evaluation.set.items,
            evaluation.set.id
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clip_inventory_discovers_voices_and_rejects_missing_reference_audio() {
        std::fs::create_dir_all("target/scratch").unwrap();
        let directory = tempfile::tempdir_in("target/scratch").unwrap();
        let audio = directory.path().join("audio");
        std::fs::create_dir(&audio).unwrap();
        std::fs::write(audio.join("p01-daniel.wav"), []).unwrap();
        std::fs::write(audio.join("p01-ufuk1.wav"), []).unwrap();
        std::fs::write(audio.join("notes.txt"), []).unwrap();
        let phrases = scoring::phrases("id\ttext\np01\tReference words\n").unwrap();
        let found = clips(directory.path(), &phrases).unwrap();
        assert_eq!(
            found
                .iter()
                .map(|clip| (clip.phrase.as_str(), clip.voice.as_str()))
                .collect::<Vec<_>>(),
            [("p01", "daniel"), ("p01", "ufuk1")]
        );
        let phrases =
            scoring::phrases("id\ttext\np01\tReference words\np02\tMissing clip\n").unwrap();
        assert!(clips(directory.path(), &phrases).is_err());
    }

    #[test]
    fn options_accept_daemon_socket_form_and_require_new_output_path() {
        let options = Options::parse(
            [
                "--subc=socket",
                "--output",
                "new-results.tsv",
                "--credential",
                "openai=invented-credential-id",
            ]
            .into_iter()
            .map(String::from),
        )
        .unwrap();
        assert_eq!(options.subc, PathBuf::from("socket"));
        assert_eq!(options.credentials["openai"], "invented-credential-id");
        assert!(Options::parse(["--subc", "socket"].into_iter().map(String::from)).is_err());
    }
}
