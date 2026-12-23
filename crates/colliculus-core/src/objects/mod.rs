//! Object operations; uploads and retention are implemented by the object store.

use crate::store::Migration;
use async_trait::async_trait;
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
    async fn read(&self, _principal: &str, _request: ReadRequest) -> Result<ReadAnswer, Refusal> {
        Err(not_implemented("media.read"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("objects.startup"))
    }
    /// Earliest idle-upload or unreferenced-object deadline on the module clock.
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    /// Consume all object deadlines through `now_ms`, including their stored bytes.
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
