use async_trait::async_trait;
use serde_json::Value;

use super::PeerError;

/// Context reads and head-lease cleanup never depend on a concrete connection or store.
/// The input clients own decoding the foreign modules' evolving response shapes.
#[async_trait]
pub trait ContextInputs: Send + Sync {
    async fn fleet_identity(&self, params: Value) -> Result<Value, PeerError>;
    async fn enumerate(&self, params: Value) -> Result<Value, PeerError>;
    async fn runner_head_locate(&self, params: Value) -> Result<Value, PeerError>;
    async fn head_reader_end(&self, params: Value) -> Result<Value, PeerError>;
    async fn memories(&self, params: Value) -> Result<Value, PeerError>;
    async fn summaries(&self, params: Value) -> Result<Value, PeerError>;
    async fn recent(&self, params: Value) -> Result<Value, PeerError>;
    async fn head_reader_board(&self, params: Value) -> Result<Value, PeerError>;
    async fn catalog_list(&self) -> Result<Value, PeerError>;
}

#[async_trait]
pub(crate) trait UsageCatalogInputs: ContextInputs {
    async fn supervisor_list(&self) -> Result<Value, PeerError>;
}
