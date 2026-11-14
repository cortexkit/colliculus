//! Streaming vendor boundary; the caller owns validation, admission and persistence.

use async_trait::async_trait;
use cortexkit_role_media::{streams::Segment, streams::StreamEvent, usage::Measurement};

use super::{EngineCredential, EngineFailure};

/// The catalog base is captured for this stream, not looked up again while it runs.
pub struct StreamEngineRequest {
    pub base_url: String,
    pub credential: EngineCredential,
}

#[derive(Debug, Clone)]
pub struct StreamEngineReport {
    pub segments: Vec<Segment>,
    /// Empty means the vendor reported nothing, not that the stream used zero audio.
    pub measurements: Vec<Measurement>,
    pub failure: Option<EngineFailure>,
}

#[derive(Debug, Clone)]
pub enum StreamUpdate {
    Event(StreamEvent),
    /// Incremental vendor measurements, independent of the cumulative terminal totals.
    /// Persist each increment once; the terminal report already includes it.
    Usage(Vec<Measurement>),
    Finished(StreamEngineReport),
}

#[async_trait]
pub trait StreamEngine: Send + Sync {
    async fn open(
        &self,
        request: StreamEngineRequest,
    ) -> Result<Box<dyn StreamSession>, EngineFailure>;
}

#[async_trait]
pub trait StreamSession: Send {
    /// Returns only after the append has been written to the vendor socket.
    async fn append_audio(&mut self, audio: &[u8]) -> Result<(), EngineFailure>;
    /// Stops input and starts a bounded wait for results from previously submitted audio.
    async fn end_input(&mut self) -> Result<(), EngineFailure>;
    /// May be cancelled while waiting for the next stream update. Returns Finished once, then None.
    async fn next_update(&mut self) -> Option<StreamUpdate>;
    /// Also available when the caller must end the stream for an external reason.
    fn report(&self) -> StreamEngineReport;
}
