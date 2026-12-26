use std::{sync::Arc, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::{audio_duration_ms, TOOL_PRINCIPAL},
    objects::{ObjectService, StoredFor},
    privacy::rule_for,
};
use cortexkit_role_media::{
    bias::Bias,
    describe::{language_matches, mime_matches, Engine, Kind},
    errors::RefusalClass,
    jobs::{check_input, JobInput, TranscribeInput},
    objects::{MediaValue, UploadState, UploadStatusRequest},
    CHUNK_MAX,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;
use tokio::time::{timeout, timeout_at, Instant};

use crate::{
    peers::{PeerError, PeerTransport},
    service::image_tool::Cancel,
};

use super::{
    admission::{MediaTools, Subject, PEER_BOUND},
    codes::Code,
    scope::{refusal, ScopeError},
    store::Task,
};

pub(super) const READ_CAPABILITY: &str = "artifact-module-reader/v1";
const READ_RANGE_MAX: u64 = 1_048_576;
const TRANSCRIBE_READ_MAX: u64 = 25 * 1024 * 1024;
/// A long recording takes many calls, and hashing and measuring it takes a while.
const READ_BOUND: Duration = Duration::from_secs(60);
/// How long the stored copy of a recording is used for further tries.
const COPY_REUSE_MS: u64 = 30 * 60 * 1000;
/// A transcript without the right spelling of names is better than a slow answer.
const HINTS_BOUND: Duration = Duration::from_secs(2);
const STAT: &str = "artifact.stat";
const READ_RANGE: &str = "artifact.read_range";

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Input {
    #[serde(flatten)]
    artifact: Artifact,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
    /// The names that go along. They are part of what is approved, because some
    /// engines cost more with them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bias: Option<Bias>,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
struct Artifact {
    artifact_id: String,
    size: u64,
    sha256: String,
    mime: String,
    duration_ms: u64,
}

#[derive(Deserialize)]
struct StatReply {
    result: Stat,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stat {
    artifact_id: String,
    size: u64,
    mime: String,
    sha256: Option<String>,
}

impl Input {
    pub(super) fn duration_ms(&self) -> u64 {
        self.artifact.duration_ms
    }

    fn media_facts(&self) -> MediaValue {
        MediaValue::new(
            self.artifact.mime.clone(),
            self.artifact.size,
            self.artifact.sha256.clone(),
        )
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
            read_artifact(peer, stat, READ_BOUND)
                .await
                .map_err(unreadable)
        };
        let hints = async { Ok(self.spelling_hints(&owner.agent, engine).await) };
        let ((artifact, _), bias) = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::ArtifactUnavailable.into()),
            result = timeout_at(deadline, async { tokio::try_join!(read, hints) }) => {
                result.map_err(|_| Code::ArtifactUnavailable)??
            }
        };
        if let Some(max) = engine
            .max_duration_ms
            .filter(|max| artifact.duration_ms > *max)
        {
            return Err(too_long(max));
        }
        let input = Input {
            artifact,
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

    /// Read the recording again, check that it is still what was approved, and
    /// prepare it for the lane. A long one is stored first. A position keeps that
    /// copy for its next try, so a lane that refuses it again and again doesn't
    /// leave a copy each time. An error that passes by itself before `deadline` is
    /// returned as it is, and the caller tries again.
    pub(super) async fn reread_transcription(
        &self,
        task: &mut Task,
        index: usize,
        input: &Input,
        engine: &Engine,
        objects: &dyn ObjectService,
        deadline: u64,
    ) -> Result<Result<JobInput, Code>, ScopeError> {
        let cap = read_cap(engine).min(input.artifact.size);
        let result = self
            .scoped(task, "prefrontal", |peer, _| async move {
                let id = &input.artifact.artifact_id;
                let read = async {
                    let stat = stat_artifact(&peer, id, cap, PEER_BOUND).await?;
                    read_artifact(peer.clone(), stat, PEER_BOUND).await
                };
                timeout(READ_BOUND, read)
                    .await
                    .map_err(|_| PeerError::Unavailable)?
            })
            .await;
        let bytes = match result {
            Ok((artifact, bytes)) if artifact == input.artifact => bytes,
            Err(error) if self.wait_for(&error, deadline).is_some() => return Err(error),
            Ok(_) | Err(ScopeError::Peer(_) | ScopeError::Artifact) => {
                return Ok(Err(Code::InputUnavailable))
            }
            Err(error) => return Err(error),
        };
        let audio = input.media_facts();
        if audio.bytes <= CHUNK_MAX {
            return Ok(Ok(input.job_input(audio.with_data(STANDARD.encode(bytes)))));
        }
        let now = self.clock.now_ms();
        let position = self.position_mut(task, index).map_err(ScopeError::Store)?;
        if let Some(copy) = position.input_copy.clone() {
            // The content was just compared with what the copy was made from. But
            // the copy expires after an hour, and must not do so before the job
            // has it.
            let fresh = position
                .input_copied_at_ms
                .is_some_and(|at| now < at.saturating_add(COPY_REUSE_MS));
            let status = objects
                .upload_status(TOOL_PRINCIPAL, UploadStatusRequest::new(copy.clone()))
                .await;
            if fresh && status.is_ok_and(|status| status.state == UploadState::Committed) {
                return Ok(Ok(input.job_input(audio.with_object_id(copy))));
            }
            // What can't be removed now expires by itself.
            let _ = objects.discard(TOOL_PRINCIPAL, &copy).await;
        }
        let stored = objects
            .store_bytes(
                TOOL_PRINCIPAL,
                &audio.mime,
                &bytes,
                audio.sha256.clone(),
                StoredFor::Input,
            )
            .await;
        let copy = match stored {
            Ok(stored) => stored.object_id,
            // The disk may be full, or the store in use. That passes, and the task has
            // been approved already.
            Err(refusal) if refusal.detail.class == RefusalClass::Transient => {
                return Err(ScopeError::Busy)
            }
            Err(_) => None,
        };
        let Some(copy) = copy else {
            return Ok(Err(Code::EngineFailed));
        };
        position.input_copy = Some(copy.clone());
        position.input_copied_at_ms = Some(now);
        self.save_task(task).map_err(ScopeError::Store)?;
        Ok(Ok(input.job_input(audio.with_object_id(copy))))
    }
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

fn decode_stat(reply: &[u8], id: &str, cap: u64) -> Result<Stat, PeerError> {
    let StatReply { result: stat } =
        serde_json::from_slice(reply).map_err(|_| PeerError::InvalidReply)?;
    if stat.artifact_id != id || stat.size == 0 || stat.size > cap || stat.mime.trim().is_empty() {
        return Err(PeerError::InvalidReply);
    }
    Ok(stat)
}

async fn bounded_call(
    peer: &Arc<dyn PeerTransport>,
    method: &str,
    params: Value,
    bound: Duration,
) -> Result<Vec<u8>, PeerError> {
    timeout(bound, peer.call(method, params))
        .await
        .map_err(|_| PeerError::Unavailable)?
}

async fn stat_artifact(
    peer: &Arc<dyn PeerTransport>,
    id: &str,
    cap: u64,
    bound: Duration,
) -> Result<Stat, PeerError> {
    let reply = bounded_call(peer, STAT, json!({"artifactId":id}), bound).await?;
    decode_stat(&reply, id, cap)
}

/// Every call of its own has to be answered within `call_bound`.
async fn read_artifact(
    peer: Arc<dyn PeerTransport>,
    stat: Stat,
    call_bound: Duration,
) -> Result<(Artifact, Vec<u8>), PeerError> {
    let id = &stat.artifact_id;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(usize::try_from(stat.size).map_err(|_| PeerError::InvalidReply)?)
        .map_err(|_| PeerError::InvalidReply)?;
    let mut offset = 0;
    while offset < stat.size {
        let length = (stat.size - offset).min(READ_RANGE_MAX);
        let chunk = bounded_call(
            &peer,
            READ_RANGE,
            json!({"artifactId":id,"offset":offset,"length":length}),
            call_bound,
        )
        .await
        .inspect_err(|error| {
            // Reopening the artifact route cannot make an oversized range valid.
            if refusal(error) == Some("range_too_large") {
                tracing::error!(
                    artifact_id = %id,
                    code = "range_too_large",
                    "transcription read range exceeds the provider limit"
                );
            }
        })?;
        if chunk.len() as u64 != length {
            return Err(PeerError::InvalidReply);
        }
        bytes.extend(chunk);
        offset += length;
    }

    // Container probing can fall back to decoding packets. Keep it off the peer
    // I/O executor, and always hash the bytes actually delivered by the ranges.
    tokio::task::spawn_blocking(move || {
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        if stat.sha256.is_some_and(|expected| sha256 != expected) {
            return Err(PeerError::InvalidReply);
        }
        let duration_ms = audio_duration_ms(bytes.clone(), &stat.mime)
            .filter(|duration| *duration != 0)
            .ok_or(PeerError::InvalidReply)?;
        Ok((
            Artifact {
                artifact_id: stat.artifact_id,
                size: stat.size,
                sha256,
                mime: stat.mime,
                duration_ms,
            },
            bytes,
        ))
    })
    .await
    .map_err(|_| PeerError::InvalidReply)?
}

#[cfg(test)]
mod tests {
    use cortexkit_role_media::objects::verify_object;

    use super::*;

    #[test]
    fn scoped_artifact_read_vectors_match_the_reader() {
        let stat: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/peers/artifact-reads/stat.json"
        ))
        .unwrap();
        let range: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/peers/artifact-reads/read-range.json"
        ))
        .unwrap();
        let body = include_bytes!("../../../tests/fixtures/peers/artifact-reads/read-range.bin");
        let id = stat["request"]["params"]["artifactId"].as_str().unwrap();
        assert_eq!(stat["request"]["method"], STAT);
        let facts = decode_stat(&serde_json::to_vec(&stat["reply"]).unwrap(), id, 12).unwrap();
        assert_eq!(facts.size, 12);
        assert_eq!(facts.mime, "audio/wav");
        assert!(facts.sha256.is_some());
        assert_eq!(range["request"]["method"], READ_RANGE);
        assert_eq!(range["request"]["params"]["artifactId"], id);
        assert_eq!(range["frame"]["binary"], true);
        let offset = range["request"]["params"]["offset"].as_u64().unwrap();
        let length = range["request"]["params"]["length"].as_u64().unwrap();
        assert_eq!(offset + length, facts.size);
        assert_eq!(range["body"]["size"], length);
        verify_object(body, length, range["body"]["sha256"].as_str().unwrap()).unwrap();
    }
}
