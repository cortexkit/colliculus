//! Object operations; uploads and retention are implemented by the object store.

use crate::store::Migration;
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    objects::*,
};

pub fn migrations() -> &'static [Migration] {
    &[]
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
