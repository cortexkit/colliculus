use std::{sync::Arc, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::TOOL_PRINCIPAL,
    objects::{ObjectService, StoredFor},
};
use cortexkit_role_media::{
    errors::RefusalClass,
    objects::{MediaValue, UploadState, UploadStatusRequest},
    CHUNK_MAX,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use crate::peers::{PeerError, PeerTransport};

use super::{
    admission::{MediaTools, PEER_BOUND},
    codes::Code,
    scope::{refusal, ScopeError},
    store::Task,
};

pub(super) const READ_CAPABILITY: &str = "artifact-module-reader/v1";
const READ_RANGE_MAX: u64 = 1_048_576;
/// A large file takes many calls before it can be hashed and measured.
pub(super) const READ_BOUND: Duration = Duration::from_secs(60);
const COPY_REUSE_MS: u64 = 30 * 60 * 1000;
const STAT: &str = "artifact.stat";
const READ_RANGE: &str = "artifact.read_range";

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub(super) struct Artifact {
    pub artifact_id: String,
    pub size: u64,
    pub sha256: String,
    pub mime: String,
}

impl Artifact {
    pub fn media_facts(&self) -> MediaValue {
        MediaValue::new(self.mime.clone(), self.size, self.sha256.clone())
    }
}

#[derive(Deserialize)]
struct StatReply {
    result: Stat,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Stat {
    artifact_id: String,
    pub size: u64,
    pub mime: String,
    sha256: Option<String>,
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

pub(super) async fn stat_artifact(
    peer: &Arc<dyn PeerTransport>,
    id: &str,
    cap: u64,
    bound: Duration,
) -> Result<Stat, PeerError> {
    let reply = bounded_call(peer, STAT, json!({"artifactId":id}), bound).await?;
    decode_stat(&reply, id, cap)
}

pub(super) async fn read_artifact(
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
                tracing::error!(artifact_id = %id, "artifact read range exceeds the provider limit");
            }
        })?;
        if chunk.len() as u64 != length {
            return Err(PeerError::InvalidReply);
        }
        bytes.extend(chunk);
        offset += length;
    }

    // Hash the delivered bytes, not just the digest reported by stat.
    tokio::task::spawn_blocking(move || {
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        if stat.sha256.is_some_and(|expected| sha256 != expected) {
            return Err(PeerError::InvalidReply);
        }
        Ok((
            Artifact {
                artifact_id: stat.artifact_id,
                size: stat.size,
                sha256,
                mime: stat.mime,
            },
            bytes,
        ))
    })
    .await
    .map_err(|_| PeerError::InvalidReply)?
}

impl MediaTools {
    /// Read and verify the whole file even when a previous try left a reusable copy.
    /// The copy is not authority to send an artifact that changed after approval.
    pub(super) async fn reread_artifact(
        &self,
        task: &mut Task,
        approved: &Artifact,
        deadline: u64,
    ) -> Result<Result<Vec<u8>, Code>, ScopeError> {
        let result = self
            .scoped(task, "prefrontal", |peer, _| async move {
                let read = async {
                    let stat =
                        stat_artifact(&peer, &approved.artifact_id, approved.size, PEER_BOUND)
                            .await?;
                    read_artifact(peer, stat, PEER_BOUND).await
                };
                timeout(READ_BOUND, read)
                    .await
                    .map_err(|_| PeerError::Unavailable)?
            })
            .await;
        match result {
            Ok((artifact, bytes)) if &artifact == approved => Ok(Ok(bytes)),
            Err(error) if self.wait_for(&error, deadline).is_some() => Err(error),
            Ok(_) | Err(ScopeError::Peer(_) | ScopeError::Artifact) => {
                Ok(Err(Code::InputUnavailable))
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn prepare_input(
        &self,
        task: &mut Task,
        index: usize,
        media: MediaValue,
        bytes: &[u8],
        objects: &dyn ObjectService,
    ) -> Result<Result<MediaValue, Code>, ScopeError> {
        if media.bytes <= CHUNK_MAX {
            return Ok(Ok(media.with_data(STANDARD.encode(bytes))));
        }
        let now = self.clock.now_ms();
        let position = self.position_mut(task, index).map_err(ScopeError::Store)?;
        if let Some(copy) = position.input_copy.clone() {
            // The object expires after an hour; leave time for the lane to take it.
            let fresh = position
                .input_copied_at_ms
                .is_some_and(|at| now < at.saturating_add(COPY_REUSE_MS));
            let status = objects
                .upload_status(TOOL_PRINCIPAL, UploadStatusRequest::new(copy.clone()))
                .await;
            if fresh && status.is_ok_and(|status| status.state == UploadState::Committed) {
                return Ok(Ok(media.with_object_id(copy)));
            }
            // What can't be removed now expires by itself.
            let _ = objects.discard(TOOL_PRINCIPAL, &copy).await;
        }
        let stored = objects
            .store_bytes(
                TOOL_PRINCIPAL,
                &media.mime,
                bytes,
                media.sha256.clone(),
                StoredFor::Input,
            )
            .await;
        let copy = match stored {
            Ok(stored) => stored.object_id,
            // A full or busy disk can recover while the approval is still valid.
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
        Ok(Ok(media.with_object_id(copy)))
    }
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
