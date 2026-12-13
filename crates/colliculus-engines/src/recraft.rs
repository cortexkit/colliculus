//! Recraft V4.1 raster generation with inline results.

use crate::{
    direct_image::{failure, scope_mismatch, ImageHttp, MAX_IMAGE_BYTES},
    engine::{visual::invalid_request, Engine, EngineFailure, EngineReport, EngineRequest},
    gemini::decoded_image,
    openai::common::Outcome,
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{ImageInput, ImageOutput, JobInput, JobOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::{json, Value};
use std::time::Duration;

const MODEL: &str = "recraftv4_1";
const CREDITS_PER_IMAGE: u64 = 35;
const MAX_REPLY_BYTES: usize = 4 * MAX_IMAGE_BYTES.div_ceil(3) + 64 * 1024;
const RATIOS: &[&str] = &[
    "1:1", "2:1", "1:2", "3:2", "2:3", "4:3", "3:4", "5:4", "4:5", "6:10", "14:10", "10:14",
    "16:9", "9:16",
];
const SIZES: &[&str] = &[
    "1024x1024",
    "1536x768",
    "768x1536",
    "1280x832",
    "832x1280",
    "1216x896",
    "896x1216",
    "1152x896",
    "896x1152",
    "832x1344",
    "1280x896",
    "896x1280",
    "1344x768",
    "768x1344",
];

fn generation(input: &ImageInput) -> Result<(Value, &'static str), Refusal> {
    if input.prompt.trim().is_empty() || input.prompt.chars().count() > 10_000 {
        return Err(invalid_request("input.prompt"));
    }
    let size = match (input.size.as_deref(), input.aspect_ratio.as_deref()) {
        (Some(size), None) if SIZES.contains(&size) => size,
        (None, Some(ratio)) if RATIOS.contains(&ratio) => ratio,
        (None, Some(_)) => return Err(invalid_request("input.aspect_ratio")),
        _ => return Err(invalid_request("input.size")),
    };
    if input.resolution.is_some() {
        return Err(invalid_request("input.resolution"));
    }
    if input.quality.is_some() {
        return Err(invalid_request("input.quality"));
    }
    if input
        .references
        .as_ref()
        .is_some_and(|references| !references.is_empty())
    {
        return Err(invalid_request("input.references"));
    }
    let (format, mime) = match input.format.as_deref() {
        None | Some("image/webp") => ("webp", "image/webp"),
        Some("image/png") => ("png", "image/png"),
        _ => return Err(invalid_request("input.format")),
    };
    // The base64 response is documented and avoids trusting an unspecified
    // download host. The media contract requests one image per generation.
    Ok((
        json!({
            "prompt": input.prompt, "model": MODEL, "size": size, "n": 1,
            "response_format": "b64_json", "image_format": format,
        }),
        mime,
    ))
}

fn is_billing(status: u16, body: &Value) -> bool {
    status == 400 && body["code"] == "not_enough_credits"
}

fn output(reply: &Value, mime: &str) -> Result<JobOutput, EngineFailure> {
    let data = reply["data"]
        .as_array()
        .ok_or_else(|| failure(Outcome::MalformedReply))?;
    let item = match data.as_slice() {
        [item] => item,
        [] => return Err(failure(Outcome::EmptyResult)),
        _ => return Err(failure(Outcome::MalformedReply)),
    };
    let encoded = item["b64_json"]
        .as_str()
        .ok_or_else(|| failure(Outcome::MalformedReply))?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| failure(Outcome::MalformedReply))?;
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(failure(Outcome::MalformedReply));
    }
    let image = decoded_image(mime, &bytes).ok_or_else(|| failure(Outcome::MalformedReply))?;
    Ok(JobOutput::Image(ImageOutput::new(vec![image])))
}

#[derive(Default)]
pub struct Recraft {
    http: ImageHttp,
}

impl Recraft {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.http.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Recraft {
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Image(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        let (body, mime) = generation(input)?;
        let mut measurements = None;
        let outcome = async {
            let credential = request.credential.as_ref().ok_or_else(scope_mismatch)?;
            let reply = self
                .http
                .json(
                    &request.url,
                    Some(&body),
                    credential,
                    MAX_REPLY_BYTES,
                    is_billing,
                )
                .await?;
            let output = output(&reply, mime)?;
            // A charge of 35 credits states one billed raster image. If the
            // reported charge differs, the reply only attests the output count.
            let measure = if reply["credits"].as_u64() == Some(CREDITS_PER_IMAGE) {
                Measure::Billed
            } else {
                Measure::Observed
            };
            measurements = Some(vec![Measurement::new(
                MeasurementRole::OutputImage,
                Unit::Image,
                "1".into(),
                measure,
                Source::VendorReply,
            )]);
            Ok(output)
        }
        .await;
        let mut report =
            EngineReport::new(outcome, measurements, None, request.decoded_duration_ms);
        report.selectors = price_selectors(Family::Recraft, &request.request.input, &request.terms);
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
