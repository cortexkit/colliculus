//! Inworld TTS-2 synchronous speech synthesis and reply-based metering.

use crate::{
    engine::{Engine, EngineReport, EngineRequest},
    inline_speech::{self, AudioFormat, InlineSpeech, WAV},
    openai::common::{self, Outcome},
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;

const MODEL: &str = "inworld-tts-2";
// The synchronous API reference uses these IDs. Other voices are discoverable
// through Inworld's account-specific catalog, not a static list.
const VOICES: &[&str] = &["Ashley", "Dennis"];
const TEXT_LIMIT: usize = 2_000;
const MAX_AUDIO_BYTES: usize = 16 * 1024 * 1024;
// Base64 expands the audio; also leave room for the usage envelope.
const MAX_REPLY_BYTES: usize = MAX_AUDIO_BYTES.div_ceil(3) * 4 + 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reply {
    audio_content: String,
    usage: ReplyUsage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplyUsage {
    processed_characters_count: u64,
    model_id: String,
}

#[derive(Default)]
pub struct Inworld(pub(crate) InlineSpeech);

impl Inworld {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Inworld {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let input = inline_speech::synthesize_input(&request.request.input, VOICES)?;
        if request.request.model != MODEL {
            return Err(inline_speech::invalid_request("model"));
        }
        if input.text.encode_utf16().count() > TEXT_LIMIT {
            return Err(inline_speech::invalid_request("input.text"));
        }
        let (format, encoding) = match input.format.as_str() {
            WAV => (AudioFormat::Wav, "WAV"),
            "audio/mpeg" => (AudioFormat::Mp3, "MP3"),
            "audio/ogg" => (AudioFormat::OggOpus, "OGG_OPUS"),
            "audio/flac" => (AudioFormat::Flac, "FLAC"),
            _ => return Err(inline_speech::invalid_request("input.format")),
        };
        let body = json!({
            "text": input.text,
            "voiceId": input.voice,
            "modelId": MODEL,
            "audioConfig": {"audioEncoding": encoding},
        });
        let malformed = || inline_speech::failure(Outcome::MalformedReply);
        let mut measurements = None;
        let outcome = async {
            let response = self
                .0
                .post(
                    &request.url,
                    request.credential.as_ref(),
                    &body,
                    "application/json",
                    None,
                    Some(StatusCode::PAYMENT_REQUIRED),
                )
                .await?;
            let reply = inline_speech::bounded_bytes(response, MAX_REPLY_BYTES).await?;
            let reply: Reply = serde_json::from_slice(&reply).map_err(|_| malformed())?;
            if reply.usage.model_id != MODEL
                || reply.usage.processed_characters_count > TEXT_LIMIT as u64
            {
                return Err(malformed());
            }
            // Inworld reports the billed units even if the returned audio is unusable.
            measurements = Some(vec![Measurement::new(
                MeasurementRole::Input,
                Unit::new("utf16_unit"),
                reply.usage.processed_characters_count.to_string(),
                Measure::Billed,
                Source::VendorReply,
            )]);
            let bytes = STANDARD
                .decode(reply.audio_content)
                .map_err(|_| malformed())?;
            if bytes.len() > MAX_AUDIO_BYTES {
                return Err(malformed());
            }
            format.check(&bytes)?;
            Ok(JobOutput::Synthesize(SynthesizeOutput::new(
                common::inline_media(format.mime(), &bytes),
            )))
        }
        .await;
        let mut report =
            EngineReport::new(outcome, measurements, None, request.decoded_duration_ms);
        report.selectors = price_selectors(Family::Inworld, &request.request.input, &request.terms);
        Ok(report)
    }
}
