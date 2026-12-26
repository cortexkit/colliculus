//! Object operations; uploads and retention are implemented by the object store.

use crate::store::Migration;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    objects::*,
};

mod output;
mod sqlite;
pub(crate) use sqlite::forget_job;
pub use sqlite::Objects;

pub fn migrations() -> &'static [Migration] {
    sqlite::MIGRATIONS
}

pub fn not_implemented(operation: &str) -> Refusal {
    Refusal::new(
        "not_implemented".into(),
        format!("{operation} is not implemented"),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

/// Who needs an object that this process stores by itself.
#[derive(Debug, Clone, Copy)]
pub enum StoredFor<'a> {
    /// Input for a job that is still to be submitted. It expires like an upload
    /// unless a job refers to it.
    Input,
    /// Output of this running job. It is kept until the job lets go of it.
    Job(&'a str),
    /// An answer that the caller gets right now. It expires an hour after its
    /// last read.
    Answer,
}

/// The framed form deliberately has no base64 `data` member.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadAppendHead {
    pub upload_id: String,
    pub offset: u64,
}

#[async_trait]
pub trait ObjectService: Send + Sync {
    /// Keep engine results within inline and encoded-answer limits before the
    /// job and its immutable usage record are finalized together.
    async fn prepare_output(
        &self,
        principal: &str,
        job_id: &str,
        output: cortexkit_role_media::jobs::JobOutput,
    ) -> Result<cortexkit_role_media::jobs::JobOutput, Refusal> {
        output::prepare(self, principal, job_id, output).await
    }
    /// Re-check and pin an input in the same transaction that accepts its job.
    /// Implementations must use this connection, not lock their store again.
    fn reference_for_job_in_transaction(
        &self,
        _transaction: &rusqlite::Connection,
        _principal: &str,
        _value: &MediaValue,
        _field: &str,
        _job_id: &str,
    ) -> Result<(), Refusal> {
        Err(not_implemented("objects.reference_for_job_in_transaction"))
    }
    /// Resolve stored input facts and bytes without extending retention. Submit may
    /// still refuse after validation, and refused submits must leave no writes.
    async fn resolve_input(
        &self,
        _principal: &str,
        _value: &MediaValue,
        _field: &str,
    ) -> Result<(MediaValue, Vec<u8>), Refusal> {
        Err(not_implemented("objects.resolve_input"))
    }
    async fn upload_begin(
        &self,
        _principal: &str,
        _request: UploadBeginRequest,
    ) -> Result<UploadBeginAnswer, Refusal> {
        Err(not_implemented("media.upload_begin"))
    }
    async fn upload_append(
        &self,
        _principal: &str,
        _request: UploadAppendRequest,
    ) -> Result<UploadAppendAnswer, Refusal> {
        Err(not_implemented("media.upload_append"))
    }
    async fn upload_append_framed(
        &self,
        _principal: &str,
        _head: UploadAppendHead,
        _payload: &[u8],
    ) -> Result<UploadAppendAnswer, Refusal> {
        Err(not_implemented("media.upload_append"))
    }
    async fn upload_status(
        &self,
        _principal: &str,
        _request: UploadStatusRequest,
    ) -> Result<UploadStatusAnswer, Refusal> {
        Err(not_implemented("media.upload_status"))
    }
    async fn upload_commit(
        &self,
        _principal: &str,
        _request: UploadCommitRequest,
    ) -> Result<UploadCommitAnswer, Refusal> {
        Err(not_implemented("media.upload_commit"))
    }
    async fn read(&self, principal: &str, request: ReadRequest) -> Result<ReadAnswer, Refusal> {
        let bytes = self.read_bytes(principal, request).await?;
        Ok(ReadAnswer::new(STANDARD.encode(bytes)))
    }
    /// `media.read` for callers in this process, which don't need base64.
    async fn read_bytes(
        &self,
        _principal: &str,
        _request: ReadRequest,
    ) -> Result<Vec<u8>, Refusal> {
        Err(not_implemented("media.read"))
    }
    /// Store bytes that are already complete as a committed object. `sha256` is
    /// the digest that the caller has just taken of these bytes; it isn't
    /// taken again.
    async fn store_bytes(
        &self,
        _principal: &str,
        _mime: &str,
        _bytes: &[u8],
        _sha256: String,
        _stored_for: StoredFor<'_>,
    ) -> Result<MediaValue, Refusal> {
        Err(not_implemented("objects.store_bytes"))
    }
    /// Remove an input that this process stored itself and that no job will be
    /// submitted with any more. While a job still refers to it, it stays.
    async fn discard(&self, _principal: &str, _object_id: &str) -> Result<(), Refusal> {
        Err(not_implemented("objects.discard"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("objects.startup"))
    }
    /// Earliest idle-upload or unreferenced-object deadline on the module clock.
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    /// Remove a batch of the objects that are due at `now_ms`, oldest first, with
    /// their bytes. What is left stays due, so the timer comes back for it.
    async fn fire_timer(&self, _now_ms: u64) -> Result<(), Refusal> {
        Err(not_implemented("objects.fire_timer"))
    }
    /// Protect a committed input or result while its job is open.
    async fn reference_for_job(
        &self,
        _principal: &str,
        _object_id: &str,
        _job_id: &str,
    ) -> Result<(), Refusal> {
        Err(not_implemented("objects.reference_for_job"))
    }
    /// Start retention after a job ends; later reads extend its objects' deadlines.
    async fn job_ended(&self, _job_id: &str, _ended_at_ms: u64) -> Result<(), Refusal> {
        Err(not_implemented("objects.job_ended"))
    }
    /// `job_ended` for a job whose results still have to be handed on: its
    /// references to `kept` stay as they are until a later `job_ended`.
    async fn job_ended_except(
        &self,
        _job_id: &str,
        _ended_at_ms: u64,
        _kept: &[String],
    ) -> Result<(), Refusal> {
        Err(not_implemented("objects.job_ended_except"))
    }
    /// Open an ended job's references to these objects again, as far as the
    /// objects still exist.
    async fn reopen_for_job(&self, _job_id: &str, _object_ids: &[String]) -> Result<(), Refusal> {
        Err(not_implemented("objects.reopen_for_job"))
    }
    /// A caller was just given these ids in a job's result. That counts like a
    /// read, so the caller has time to fetch them.
    async fn result_fetched(&self, _object_ids: &[String]) -> Result<(), Refusal> {
        Ok(())
    }
}

#[derive(Default)]
pub struct StubObjects;
impl ObjectService for StubObjects {}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn both_upload_forms_refuse_without_implementation() {
        let service = StubObjects;
        assert_eq!(
            service
                .upload_append(
                    "alice",
                    UploadAppendRequest::new("u".into(), 0, "AA==".into())
                )
                .await
                .unwrap_err()
                .code,
            "not_implemented"
        );
        assert_eq!(
            service
                .upload_append_framed(
                    "alice",
                    UploadAppendHead {
                        upload_id: "u".into(),
                        offset: 0
                    },
                    &[0]
                )
                .await
                .unwrap_err()
                .code,
            "not_implemented"
        );
        assert!(serde_json::from_str::<UploadAppendHead>(
            r#"{"upload_id":"u","offset":0,"data":"AA=="}"#
        )
        .is_err());
    }
}
