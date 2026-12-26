use super::{queue::failure, Fal};
use crate::engine::{
    common::{self, Outcome},
    http::SPEECH_BYTES,
    polled, CancelSlot, EngineReport, EngineRequest,
};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::json;
use std::sync::Arc;

const MAX_CHARACTERS: usize = 5_000;

impl Fal {
    pub(super) async fn synthesize(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let JobInput::Synthesize(input) = request.request.input else {
            return Err(common::invalid_input());
        };
        let characters = input.text.chars().count();
        if characters > MAX_CHARACTERS {
            return Err(Refusal::new(
                "input_too_large".into(),
                "fal speech input exceeds 5,000 characters".into(),
                RefusalDetail::new(RefusalClass::Permanent)
                    .with_members([("field".into(), json!("input.text"))].into()),
            ));
        }
        if input.text.trim().is_empty() || input.voice.trim().is_empty() {
            return Err(common::invalid_input());
        }
        let format = match input.format.as_str() {
            "audio/mpeg" => "mp3",
            "audio/flac" => "flac",
            _ => return Err(common::invalid_input()),
        };
        let credential = request.credential.ok_or_else(|| {
            Refusal::new(
                "credential_scope_mismatch".into(),
                "fal requires a scoped credential".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )
        })?;
        let body = json!({
            "text": input.text,
            "voice_setting": {"voice_id": input.voice},
            "audio_setting": {"format": format},
            "output_format": "url"
        });
        let mut vendor_id = None;
        let mut done = false;
        let outcome = async {
            let reply = self
                .queue(
                    &request.url,
                    &body,
                    Arc::new(credential),
                    request.vendor_job.as_ref(),
                    cancel,
                    &mut vendor_id,
                )
                .await?;
            let url = reply
                .pointer("/audio/url")
                .and_then(|v| v.as_str())
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            // The speech is billed even if the separate download fails.
            done = true;
            let bytes = polled::answer(self.poll_interval, self.timeout, || {
                self.download(url, &input.format, SPEECH_BYTES)
            })
            .await?;
            Ok(JobOutput::Synthesize(SynthesizeOutput::new(
                common::inline_media(&input.format, &bytes),
            )))
        }
        .await;
        let measurements = done.then(|| {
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
            vendor_id,
            request.decoded_duration_ms,
        ))
    }
}
