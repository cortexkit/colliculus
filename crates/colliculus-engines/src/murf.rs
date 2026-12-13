//! Murf Falcon speech synthesis and character-based usage.

use crate::{
    engine::{Engine, EngineReport, EngineRequest},
    inline_speech::{self, InlineSpeech, WAV},
    openai::common,
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{JobInput, JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::StatusCode;
use serde_json::json;
use std::time::Duration;

#[derive(Default)]
pub struct Murf(pub(crate) InlineSpeech);

impl Murf {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Murf {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Synthesize(input) = &request.request.input else {
            return Err(inline_speech::invalid("input"));
        };
        let characters = inline_speech::check_text_and_voice(&input.text, &input.voice, 3_000)?;
        if input.format != WAV {
            return Err(inline_speech::invalid("input.format"));
        }
        let body = json!({
            "text": input.text,
            "voiceId": input.voice,
            "model": request.request.model,
            "format": "WAV",
        });
        // Murf documents the WAV payload, not a response Content-Type. Accept
        // generic binary framing only if the payload has a WAV signature.
        let outcome = self
            .0
            .post_wav(
                &request.url,
                request.credential.as_ref(),
                &body,
                true,
                Some(StatusCode::PAYMENT_REQUIRED),
            )
            .await
            .map(|bytes| {
                JobOutput::Synthesize(SynthesizeOutput::new(common::inline_media(WAV, &bytes)))
            });
        let measurements = outcome.is_ok().then(|| {
            vec![Measurement::new(
                MeasurementRole::Input,
                Unit::Character,
                characters.to_string(),
                Measure::Billed,
                Source::RequestDerived,
            )]
        });
        Ok(EngineReport::new(
            outcome,
            measurements,
            None,
            request.decoded_duration_ms,
        ))
    }
}
