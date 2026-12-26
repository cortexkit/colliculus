//! Fish Audio S3 Pro speech synthesis over the inline HTTP endpoint.

use crate::{
    engine::{
        common,
        http::{bounded_bytes, SPEECH_BYTES},
        Engine, EngineReport, EngineRequest,
    },
    inline_speech::{self, AudioFormat, InlineSpeech, WAV},
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::StatusCode;
use serde_json::json;
use std::time::Duration;

const MODEL: &str = "s3-pro";
// Published in the Fish Audio quickstart; the full voice catalog is dynamic.
const VOICES: &[&str] = &[
    "ca3007f96ae7499ab87d27ea3599956a",
    "9a9cf47702da476aa4629e2506d4a857",
];

#[derive(Default)]
pub struct FishAudio(pub(crate) InlineSpeech);

impl FishAudio {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for FishAudio {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let input = inline_speech::synthesize_input(&request.request.input, VOICES)?;
        if request.request.model != MODEL {
            return Err(inline_speech::invalid_request("model"));
        }
        let (format, encoding) = match input.format.as_str() {
            WAV => (AudioFormat::Wav, "wav"),
            "audio/mpeg" => (AudioFormat::Mp3, "mp3"),
            _ => return Err(inline_speech::invalid_request("input.format")),
        };
        let body = json!({"text": input.text, "reference_id": input.voice, "format": encoding});
        let outcome = async {
            let response = self
                .0
                .post(
                    &request.url,
                    request.credential.as_ref(),
                    &body,
                    format.mime(),
                    Some(MODEL),
                    Some(StatusCode::PAYMENT_REQUIRED),
                )
                .await?;
            // The TTS schema documents inline bytes but not a response MIME.
            let bytes = bounded_bytes(response, SPEECH_BYTES)
                .await
                .map_err(inline_speech::failure)?;
            format.check(&bytes)?;
            Ok(JobOutput::Synthesize(SynthesizeOutput::new(
                common::inline_media(format.mime(), &bytes),
            )))
        }
        .await;
        let measurements = outcome.is_ok().then(|| {
            vec![Measurement::new(
                MeasurementRole::Input,
                Unit::new("utf8_byte"),
                input.text.len().to_string(),
                Measure::Billed,
                Source::RequestDerived,
            )]
        });
        let mut report =
            EngineReport::new(outcome, measurements, None, request.decoded_duration_ms);
        report.selectors =
            price_selectors(Family::FishAudio, &request.request.input, &request.terms);
        Ok(report)
    }
}
