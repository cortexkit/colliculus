//! Rime Coda speech synthesis and output-duration metering.

use crate::{
    engine::{
        common::{self, Outcome},
        Engine, EngineReport, EngineRequest,
    },
    inline_speech::{self, InlineSpeech, WAV},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{JobInput, JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::json;
use std::time::Duration;

#[derive(Default)]
pub struct Rime(pub(crate) InlineSpeech);

impl Rime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Rime {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Synthesize(input) = &request.request.input else {
            return Err(inline_speech::invalid("input"));
        };
        inline_speech::check_text_and_voice(&input.text, &input.voice, 1_000)?;
        if input.format != WAV {
            return Err(inline_speech::invalid("input.format"));
        }
        // The dedicated Coda host selects the model, not a JSON model field.
        let body = json!({"text": input.text, "speaker": input.voice});
        let mut measurements = None;
        let outcome = async {
            let bytes = self
                .0
                .post_wav(
                    &request.url,
                    request.credential.as_ref(),
                    &body,
                    false,
                    None,
                )
                .await?;
            let (frames, rate) = pcm_frames(&bytes)
                .ok_or_else(|| inline_speech::failure(Outcome::MalformedReply))?;
            if frames == 0 {
                return Err(inline_speech::failure(Outcome::EmptyResult));
            }
            // Rime bills output minutes but sends no count. The duration of
            // the returned PCM, measured in seconds, is the billed quantity.
            measurements = Some(vec![Measurement::new(
                MeasurementRole::OutputAudio,
                Unit::Second,
                seconds(frames, rate),
                Measure::Billed,
                Source::ProviderMeasured,
            )]);
            Ok(JobOutput::Synthesize(SynthesizeOutput::new(
                common::inline_media(WAV, &bytes),
            )))
        }
        .await;
        Ok(EngineReport::new(
            outcome,
            measurements,
            None,
            request.decoded_duration_ms,
        ))
    }
}

fn seconds(frames: u64, rate: u64) -> String {
    // Keep sample precision up to the usage contract's nine fractional digits.
    let whole = frames / rate;
    let fraction = (frames % rate) * 1_000_000_000 / rate;
    if fraction == 0 {
        return whole.to_string();
    }
    format!("{whole}.{fraction:09}")
        .trim_end_matches('0')
        .to_owned()
}

fn pcm_frames(wav: &[u8]) -> Option<(u64, u64)> {
    let riff_size = u32::from_le_bytes(wav.get(4..8)?.try_into().ok()?) as usize;
    if riff_size != wav.len().checked_sub(8)? {
        return None;
    }
    let mut chunks = wav.get(12..)?;
    let mut layout = None;
    while let Some(header) = chunks.get(..8) {
        let size = u32::from_le_bytes(header[4..8].try_into().ok()?) as usize;
        let (chunk, tail) = chunks[8..].split_at_checked(size)?;
        match &header[..4] {
            b"fmt " => {
                let format = chunk.get(..16)?;
                let encoding = u16::from_le_bytes(format[..2].try_into().ok()?);
                let channels = u16::from_le_bytes(format[2..4].try_into().ok()?);
                let rate = u32::from_le_bytes(format[4..8].try_into().ok()?);
                let block_align = u16::from_le_bytes(format[12..14].try_into().ok()?);
                let bits = u16::from_le_bytes(format[14..16].try_into().ok()?);
                if encoding != 1
                    || bits != 16
                    || channels == 0
                    || rate == 0
                    || block_align != channels.checked_mul(2)?
                {
                    return None;
                }
                layout = Some((usize::from(block_align), u64::from(rate)));
            }
            b"data" => {
                let (frame_bytes, rate) = layout?;
                // A header can overstate the duration of a truncated reply.
                // Count only whole frames from the bytes that actually arrived.
                return chunk
                    .len()
                    .is_multiple_of(frame_bytes)
                    .then(|| ((chunk.len() / frame_bytes) as u64, rate));
            }
            _ => {}
        }
        chunks = tail.get(size % 2..)?;
    }
    None
}
