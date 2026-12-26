use std::{sync::Arc, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::{audio_duration_ms, TOOL_PRINCIPAL},
    objects::{ObjectService, StoredFor},
};
use cortexkit_role_media::{
    describe::{language_matches, mime_matches, Engine},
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
const STAT: &str = "artifact.stat";
const READ_RANGE: &str = "artifact.read_range";

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Input {
    #[serde(flatten)]
    artifact: Artifact,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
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
            let peer = self.open_peer("prefrontal", &owner.scope, deadline).await?;
            read_artifact(peer, id.to_owned(), cap, READ_BOUND).await
        };
        let (artifact, _) = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::ArtifactUnavailable.into()),
            result = timeout_at(deadline, read) => result
                .map_err(|_| Code::ArtifactUnavailable)?
                .map_err(|_| Code::InputUnavailable)?,
        };
        if !engine
            .formats
            .iter()
            .any(|mime| mime_matches(mime, &artifact.mime))
            || engine
                .max_duration_ms
                .is_some_and(|max| artifact.duration_ms > max)
        {
            return Err(Code::field("artifact_id"));
        }
        let input = Input { artifact, language };
        check_input(&input.facts()).map_err(|_| Code::field("artifact_id"))?;
        Ok(input)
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
                let id = input.artifact.artifact_id.clone();
                timeout(READ_BOUND, read_artifact(peer, id, cap, PEER_BOUND))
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
        let Some(copy) = stored.ok().and_then(|stored| stored.object_id) else {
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

/// Every call of its own has to be answered within `call_bound`.
async fn read_artifact(
    peer: Arc<dyn PeerTransport>,
    id: String,
    cap: u64,
    call_bound: Duration,
) -> Result<(Artifact, Vec<u8>), PeerError> {
    let call = |method: &'static str, params: Value| {
        let peer = peer.clone();
        async move {
            timeout(call_bound, peer.call(method, params))
                .await
                .map_err(|_| PeerError::Unavailable)?
        }
    };
    let reply = call(STAT, json!({"artifactId":id})).await?;
    let stat = decode_stat(&reply, &id, cap)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(usize::try_from(stat.size).map_err(|_| PeerError::InvalidReply)?)
        .map_err(|_| PeerError::InvalidReply)?;
    let mut offset = 0;
    while offset < stat.size {
        let length = (stat.size - offset).min(READ_RANGE_MAX);
        let chunk = call(
            READ_RANGE,
            json!({"artifactId":id,"offset":offset,"length":length}),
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
                artifact_id: id,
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
