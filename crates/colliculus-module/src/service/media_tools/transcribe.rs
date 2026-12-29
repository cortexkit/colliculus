use std::time::Duration;

use colliculus_core::{jobs::audio_duration_ms, objects::ObjectService, privacy::rule_for};
use cortexkit_role_media::{
    bias::Bias,
    describe::{language_matches, mime_matches, Engine, Kind},
    jobs::{check_input, JobInput, TranscribeInput},
    objects::MediaValue,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;
use tokio::time::{timeout, timeout_at, Instant};

use crate::{peers::PeerError, service::image_tool::Cancel};

use super::{
    admission::{MediaTools, Subject},
    artifact_input::{read_artifact, stat_artifact, Artifact, READ_BOUND},
    codes::Code,
    scope::ScopeError,
    store::Task,
};

const TRANSCRIBE_READ_MAX: u64 = 25 * 1024 * 1024;
/// A transcript without the right spelling of names is better than a slow answer.
const HINTS_BOUND: Duration = Duration::from_secs(2);

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Input {
    #[serde(flatten)]
    artifact: Artifact,
    duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
    /// The names that go along. They are part of what is approved, because some
    /// engines cost more with them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bias: Option<Bias>,
}

impl Input {
    pub(super) fn duration_ms(&self) -> u64 {
        self.duration_ms
    }

    fn media_facts(&self) -> MediaValue {
        self.artifact
            .media_facts()
            .with_duration_ms(self.duration_ms())
    }

    fn job_input(&self, audio: MediaValue) -> JobInput {
        let mut input = TranscribeInput::new(audio);
        input.language.clone_from(&self.language);
        input.bias.clone_from(&self.bias);
        JobInput::Transcribe(input)
    }

    // Pricing and route requirements only need facts, not an inline payload or object id.
    pub(super) fn facts(&self) -> JobInput {
        self.job_input(self.media_facts())
    }
}

impl MediaTools {
    pub(super) async fn normalize_transcription(
        &self,
        owner: &Subject,
        args: Value,
        engine: &Engine,
        routed_facts: &Map<String, Value>,
        deadline: Instant,
        cancelled: &Cancel,
    ) -> Result<Input, ErrorBody> {
        let (id, language) = arguments(&args, engine)?;
        let cap = read_cap(engine).min(
            routed_facts
                .get("limit.input_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(u64::MAX),
        );
        let read = async {
            let unreadable = |_: PeerError| ErrorBody::from(Code::InputUnavailable);
            let peer = self
                .open_peer("prefrontal", &owner.scope, deadline)
                .await
                .map_err(unreadable)?;
            // A video is often too large as well, but its kind is what has to change.
            let stat = stat_artifact(&peer, id, u64::MAX, READ_BOUND)
                .await
                .map_err(unreadable)?;
            if !engine
                .formats
                .iter()
                .any(|mime| mime_matches(mime, &stat.mime))
            {
                return Err(wrong_kind_of_file(engine));
            }
            if stat.size > cap {
                return Err(too_large(cap));
            }
            let (artifact, bytes) = read_artifact(peer, stat, READ_BOUND)
                .await
                .map_err(unreadable)?;
            let duration_ms = measure_duration(bytes, artifact.mime.clone())
                .await
                .ok_or(Code::InputUnavailable)?;
            Ok((artifact, duration_ms))
        };
        let hints = async { Ok(self.spelling_hints(&owner.agent, engine).await) };
        let ((artifact, duration_ms), bias) = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::ArtifactUnavailable.into()),
            result = timeout_at(deadline, async { tokio::try_join!(read, hints) }) => {
                result.map_err(|_| Code::ArtifactUnavailable)??
            }
        };
        if let Some(max) = engine.max_duration_ms.filter(|max| duration_ms > *max) {
            return Err(too_long(max));
        }
        let input = Input {
            artifact,
            duration_ms,
            language,
            bias,
        };
        check_input(&input.facts()).map_err(|_| Code::field("artifact_id"))?;
        Ok(input)
    }

    /// The names that a voice message to this Fonso would send along, if this
    /// engine takes any and the person allows it.
    async fn spelling_hints(&self, agent: &str, engine: &Engine) -> Option<Bias> {
        let most = engine.bias_limit.as_ref().map_or(0, |limit| limit.max);
        let allowed = engine.local || rule_for(&self.config.privacy, &Kind::Transcribe).bias_remote;
        if most == 0 || !allowed {
            return None;
        }
        let reason = match timeout(HINTS_BOUND, self.context.spelling_hints(agent)).await {
            Ok(Ok(mut terms)) => {
                terms.truncate(usize::try_from(most).unwrap_or(usize::MAX));
                return (!terms.is_empty()).then(|| Bias::new(terms));
            }
            Ok(Err(error)) => error.code,
            Err(_) => "timeout".to_owned(),
        };
        tracing::info!(
            agent_id = agent,
            reason = %reason,
            "transcript without spelling hints"
        );
        None
    }

    /// Check the measured duration as well as the bytes: the duration sets the price.
    pub(super) async fn reread_transcription(
        &self,
        task: &mut Task,
        index: usize,
        input: &Input,
        engine: &Engine,
        objects: &dyn ObjectService,
        deadline: u64,
    ) -> Result<Result<JobInput, Code>, ScopeError> {
        if input.artifact.size > read_cap(engine) {
            return Ok(Err(Code::InputUnavailable));
        }
        let bytes = match self
            .reread_artifact(task, &input.artifact, deadline)
            .await?
        {
            Ok(bytes) => bytes,
            Err(code) => return Ok(Err(code)),
        };
        let duration = timeout(
            READ_BOUND,
            measure_duration(bytes.clone(), input.artifact.mime.clone()),
        )
        .await;
        if duration.ok().flatten() != Some(input.duration_ms()) {
            return Ok(Err(Code::InputUnavailable));
        }
        Ok(self
            .prepare_input(task, index, input.media_facts(), &bytes, objects)
            .await?
            .map(|audio| input.job_input(audio)))
    }
}

async fn measure_duration(bytes: Vec<u8>, mime: String) -> Option<u64> {
    // Container probing may decode audio packets, so keep it off the peer executor.
    tokio::task::spawn_blocking(move || audio_duration_ms(bytes, &mime))
        .await
        .ok()
        .flatten()
        .filter(|duration| *duration != 0)
}

fn arguments<'a>(args: &'a Value, engine: &Engine) -> Result<(&'a str, Option<String>), ErrorBody> {
    let args = args.as_object().ok_or_else(|| Code::field("arguments"))?;
    if args
        .keys()
        .any(|key| !["provider", "model", "artifact_id", "language"].contains(&key.as_str()))
    {
        return Err(Code::field("arguments"));
    }
    let id = args
        .get("artifact_id")
        .and_then(Value::as_str)
        .filter(|id| !id.trim().is_empty())
        .ok_or_else(|| Code::field("artifact_id"))?;
    let language = match args.get("language") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let language = value
                .as_str()
                .filter(|language| !language.trim().is_empty())
                .ok_or_else(|| Code::field("language"))?;
            if !engine.languages.as_ref().is_some_and(|languages| {
                languages
                    .iter()
                    .any(|declared| language_matches(declared, language))
            }) {
                return Err(Code::field("language"));
            }
            Some(language.to_owned())
        }
    };
    Ok((id, language))
}

/// Names the kinds that would work, so that the Fonso can convert the file or
/// choose another model.
fn wrong_kind_of_file(engine: &Engine) -> ErrorBody {
    let kinds = engine.formats.join(", ");
    ErrorBody::new(
        Code::InvalidParams.as_str(),
        format!("This model can't read this kind of file. It takes: {kinds}."),
    )
    .with_detail(json!({"retryable":false,"field":"artifact_id","formats":engine.formats}))
}

fn too_large(limit_bytes: u64) -> ErrorBody {
    let code = Code::TooLarge;
    ErrorBody::new(
        code.as_str(),
        format!(
            "This file is too large for this model, which takes at most {}. Choose a model \
             that takes larger files, or split the file.",
            megabytes(limit_bytes)
        ),
    )
    .with_detail(json!({"retryable":false,"field":"artifact_id","max_input_bytes":limit_bytes}))
}

fn too_long(limit_ms: u64) -> ErrorBody {
    let code = Code::TooLong;
    ErrorBody::new(
        code.as_str(),
        format!(
            "This recording is too long for this model, which takes at most {}. Choose a model \
             that takes longer recordings, or split the recording.",
            minutes(limit_ms)
        ),
    )
    .with_detail(json!({"retryable":false,"field":"artifact_id","max_duration_ms":limit_ms}))
}

/// Rounded down, so nobody splits a file into parts that are refused again.
fn megabytes(bytes: u64) -> String {
    match bytes / (1024 * 1024) {
        0 => format!("{bytes} bytes"),
        whole => format!("{whole} MB"),
    }
}

fn minutes(ms: u64) -> String {
    match ms / 60_000 {
        0 => format!("{} seconds", ms / 1_000),
        1 => "1 minute".into(),
        whole => format!("{whole} minutes"),
    }
}

fn read_cap(engine: &Engine) -> u64 {
    engine.max_input_bytes.unwrap_or(TRANSCRIBE_READ_MAX)
}
