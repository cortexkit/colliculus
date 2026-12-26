//! What a finished job made, on its way to becoming an artifact.

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::{read_result, TOOL_PRINCIPAL},
    objects::ObjectService,
};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass},
    jobs::JobOutput,
    objects::ReadRequest,
};
use sha2::{Digest, Sha256};

use super::{runner::RunLane, scope::ScopeError, MediaKind};

pub(super) struct Output {
    pub mime: String,
    pub bytes: u64,
    sha256: String,
    source: Source,
}

enum Source {
    Inline(Vec<u8>),
    Stored(String),
}

impl RunLane {
    pub(super) async fn output(
        &self,
        kind: MediaKind,
        job_id: String,
    ) -> Result<Output, ScopeError> {
        let result = read_result(
            &*self.jobs,
            &*self.objects,
            TOOL_PRINCIPAL,
            job_id,
            &kind.kind(),
        )
        .await
        .map_err(read_error)?;
        let media = match result {
            JobOutput::Image(mut output) if output.images.len() == 1 => output.images.remove(0),
            JobOutput::Video(output) => output.video,
            JobOutput::Synthesize(output) => output.audio,
            JobOutput::Transcribe(output) => {
                let text = output.text.into_bytes();
                return Ok(Output {
                    mime: "text/plain".into(),
                    bytes: text.len() as u64,
                    sha256: format!("{:x}", Sha256::digest(&text)),
                    source: Source::Inline(text),
                });
            }
            _ => return Err(ScopeError::Unreadable),
        };
        let source = match (media.data, media.object_id) {
            (Some(data), _) => {
                Source::Inline(STANDARD.decode(data).map_err(|_| ScopeError::Unreadable)?)
            }
            (None, Some(id)) => Source::Stored(id),
            (None, None) => return Err(ScopeError::Unreadable),
        };
        Ok(Output {
            mime: media.mime,
            bytes: media.bytes,
            sha256: media.sha256,
            source,
        })
    }
}

fn read_error(refusal: Refusal) -> ScopeError {
    match refusal.detail.class {
        RefusalClass::Transient => ScopeError::Busy,
        _ => ScopeError::Unreadable,
    }
}

/// Reads an output from its start to its end, a piece at a time, so that a large
/// file is never held as a whole.
pub(super) struct Pieces<'a> {
    objects: &'a dyn ObjectService,
    output: &'a Output,
    offset: u64,
    hash: Sha256,
}

impl Output {
    pub(super) fn pieces<'a>(&'a self, objects: &'a dyn ObjectService) -> Pieces<'a> {
        Pieces {
            objects,
            output: self,
            offset: 0,
            hash: Sha256::new(),
        }
    }
}

impl Pieces<'_> {
    /// The next piece, no longer than `max`, and `None` after the last one. The
    /// last piece is held back if the whole doesn't have the digest that the job
    /// recorded, so nobody can complete a damaged file.
    pub(super) async fn next(&mut self, max: u64) -> Result<Option<Vec<u8>>, ScopeError> {
        let length = max.min(self.output.bytes - self.offset);
        if length == 0 {
            return Ok(None);
        }
        let piece = match &self.output.source {
            Source::Inline(bytes) => bytes
                .get(self.offset as usize..(self.offset + length) as usize)
                .ok_or(ScopeError::Unreadable)?
                .to_vec(),
            Source::Stored(id) => self
                .objects
                .read_bytes(
                    TOOL_PRINCIPAL,
                    ReadRequest::new(id.clone(), self.offset, length),
                )
                .await
                .map_err(read_error)?,
        };
        if piece.len() as u64 != length {
            return Err(ScopeError::Unreadable);
        }
        self.hash.update(&piece);
        self.offset += length;
        if self.offset == self.output.bytes
            && format!("{:x}", self.hash.clone().finalize()) != self.output.sha256
        {
            return Err(ScopeError::Unreadable);
        }
        Ok(Some(piece))
    }
}
