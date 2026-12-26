//! Binary text-to-speech replies with character-based usage.

use crate::engine::{
    common::{self, Outcome},
    http::{self, Collected},
    Engine, EngineReport, EngineRequest,
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput, SynthesizeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

const FAILURE: &str = "speech provider did not return usable audio";

pub struct Elevenlabs {
    client: Client,
    timeout: Duration,
}

impl Default for Elevenlabs {
    fn default() -> Self {
        Self::new()
    }
}

impl Elevenlabs {
    pub fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Elevenlabs {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Synthesize(input) = &request.request.input else {
            return Err(invalid("input"));
        };
        // A voice is one opaque segment, never a relative path or a query.
        if input.voice.is_empty() || !input.voice.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(invalid("input.voice"));
        }
        let format = match input.format.as_str() {
            "audio/mpeg" => "mp3_44100_128",
            "audio/wav" => "wav_24000",
            _ => return Err(invalid("input.format")),
        };
        let mut url = reqwest::Url::parse(&request.url).map_err(|_| invalid("model"))?;
        url.path_segments_mut()
            .map_err(|_| invalid("model"))?
            .pop_if_empty()
            .push(&input.voice);
        url.set_query(None);
        url.set_fragment(None);
        url.query_pairs_mut().append_pair("output_format", format);
        let mut builder = self.client.post(url).timeout(self.timeout).json(&json!({
            "text": input.text,
            "model_id": request.request.model,
        }));
        if let Some(credential) = &request.credential {
            builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
        }
        let duration = request.decoded_duration_ms;
        let response = match builder.send().await {
            Ok(response) => response,
            Err(_) => {
                return Ok(common::error_report(
                    Outcome::Unavailable,
                    None,
                    None,
                    None,
                    duration,
                    FAILURE,
                ))
            }
        };
        // Success is audio, not JSON. Only error bodies enter the code classifier.
        let Collected {
            status,
            headers,
            bytes,
        } = http::collect(response, http::SPEECH_BYTES).await;
        let id = headers
            .get("request-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if !status.is_success() {
            let bytes = match bytes {
                Ok(bytes) => bytes,
                Err(outcome) => {
                    return Ok(common::error_report(
                        outcome, None, None, id, duration, FAILURE,
                    ))
                }
            };
            let body = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
            let code = common::provider_code(body.pointer("/detail/status"));
            let outcome = match status.as_u16() {
                // Check quota first: invalid-key evidence without a provider code
                // would otherwise classify every 401 as a rejected credential.
                _ if code.as_deref() == Some("quota_exceeded") => Outcome::Billing,
                status if request.invalid_key_matches(status, &body, false) => {
                    Outcome::CredentialInvalid
                }
                429 => Outcome::RateLimited,
                400..=499 => Outcome::Refused,
                _ => Outcome::Unavailable,
            };
            let hint = headers
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(common::seconds_to_ms);
            return Ok(common::error_report(
                outcome, code, hint, id, duration, FAILURE,
            ));
        }
        // ElevenLabs bills text-to-speech per character, and its `character-cost`
        // header is that billed count: the request-stitching guide says it "shows
        // the cost of the generation in characters", and the account's usage
        // statistics for three Flash jobs matched the headers (60), not the
        // text's length (117). Flash's discount shows up in the count, not the
        // price. Without the header, the text's own character count is only an
        // unpriced reading, since it can differ from what ElevenLabs bills.
        let billed = headers
            .get("character-cost")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse::<i64>().ok());
        let measured = match (billed, &bytes) {
            (Some(count), _) => Some((count.to_string(), Measure::Billed, Source::VendorReply)),
            (None, Ok(_)) => Some((
                input.text.chars().count().to_string(),
                Measure::Observed,
                Source::ProviderMeasured,
            )),
            // Without its audio, a reply that names no price says nothing.
            (None, Err(_)) => None,
        };
        let measurements = measured.map(|(quantity, measure, source)| {
            vec![Measurement::new(
                MeasurementRole::Input,
                Unit::Character,
                quantity,
                measure,
                source,
            )]
        });
        let outcome = match bytes {
            Err(outcome) => Err(outcome),
            Ok(bytes) if bytes.is_empty() => Err(Outcome::EmptyResult),
            Ok(bytes) => Ok(JobOutput::Synthesize(SynthesizeOutput::new(
                common::inline_media(&input.format, &bytes),
            ))),
        }
        .map_err(|outcome| common::failure(outcome, None, None, FAILURE));
        Ok(EngineReport::new(outcome, measurements, id, duration))
    }
}

fn invalid(field: &str) -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "unsupported speech input".into(),
        RefusalDetail::new(RefusalClass::Permanent)
            .with_members([("field".into(), json!(field))].into()),
    )
}

#[cfg(test)]
mod tests;
