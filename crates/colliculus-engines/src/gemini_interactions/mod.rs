//! Gemini Interactions adapter boundary.

use crate::engine::{Engine, EngineReport, EngineRequest};
use async_trait::async_trait;
use colliculus_core::objects::not_implemented;
use cortexkit_role_media::errors::Refusal;
use std::time::Duration;

#[derive(Default)]
pub struct GeminiInteractions;

impl GeminiInteractions {
    pub fn new() -> Self {
        Self
    }

    pub fn with_timeout(self, _timeout: Duration) -> Self {
        self
    }
}

#[async_trait]
impl Engine for GeminiInteractions {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, _request: EngineRequest) -> Result<EngineReport, Refusal> {
        Err(not_implemented("engine.run"))
    }
}

#[cfg(test)]
mod tests;
