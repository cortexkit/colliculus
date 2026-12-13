//! FLUX 3.1 text-to-image jobs on Black Forest Labs' polling API.

use crate::{
    engine::{
        http::{bounded_bytes, https_url},
        visual::{billed, invalid_request},
        Engine, EngineCredential, EngineFailure, EngineReport, EngineRequest,
    },
    gemini::decoded_image,
    image_http::{failure, scope_mismatch, ImageHttp, MAX_IMAGE_BYTES},
    openai::common::Outcome,
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{ImageInput, ImageOutput, JobInput, JobOutput},
    usage::{MeasurementRole, Unit},
};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

const MAX_REPLY_BYTES: usize = 1024 * 1024;
const RATIOS: &[&str] = &[
    "21:9", "2:1", "16:9", "3:2", "7:5", "4:3", "5:4", "1:1", "4:5", "3:4", "5:7", "2:3", "9:16",
    "1:2", "9:21",
];

pub(crate) struct PricedVariant<'a> {
    pub(crate) resolution: &'a str,
    pub(crate) mode: &'a str,
    pub(crate) band: &'static str,
}

pub(crate) fn priced_variant(input: &ImageInput) -> Result<PricedVariant<'_>, Refusal> {
    let resolution = input.resolution.as_deref().unwrap_or("1MP");
    let band = match resolution {
        "1MP" => "1k",
        "2MP" => "1_5k",
        "4MP" => "2k",
        "8MP" => "2_5k",
        "12MP" => "3_5k",
        "16MP" => "4k",
        _ => return Err(invalid_request("input.resolution")),
    };
    let mode = input.quality.as_deref().unwrap_or("quality");
    if !matches!(mode, "quality" | "fast") {
        return Err(invalid_request("input.quality"));
    }
    Ok(PricedVariant {
        resolution,
        mode,
        band,
    })
}

fn generation(input: &ImageInput) -> Result<(Value, &'static str), Refusal> {
    if input.prompt.trim().is_empty() {
        return Err(invalid_request("input.prompt"));
    }
    if input.size.is_some() {
        return Err(invalid_request("input.size"));
    }
    let ratio = input
        .aspect_ratio
        .as_deref()
        .filter(|ratio| RATIOS.contains(ratio))
        .ok_or_else(|| invalid_request("input.aspect_ratio"))?;
    let variant = priced_variant(input)?;
    if input
        .references
        .as_ref()
        .is_some_and(|references| !references.is_empty())
    {
        return Err(invalid_request("input.references"));
    }
    let (format, mime) = match input.format.as_deref() {
        None | Some("image/jpeg") => ("jpeg", "image/jpeg"),
        Some("image/png") => ("png", "image/png"),
        _ => return Err(invalid_request("input.format")),
    };
    Ok((
        json!({
            "prompt": input.prompt, "aspect_ratio": ratio, "resolution": variant.resolution,
            "mode": variant.mode, "output_format": format,
        }),
        mime,
    ))
}

pub struct Bfl {
    http: ImageHttp,
    poll_interval: Duration,
}

impl Default for Bfl {
    fn default() -> Self {
        Self {
            http: ImageHttp::default(),
            poll_interval: Duration::from_secs(1),
        }
    }
}

impl Bfl {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.http.timeout = timeout;
        self
    }
}

#[derive(Deserialize)]
struct Ticket {
    id: String,
    polling_url: String,
}

fn is_billing(status: u16, _: &Value) -> bool {
    status == 402
}

fn request_id(id: String, credential: &EngineCredential) -> Option<String> {
    let key = credential.expose();
    (!id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && (key.is_empty() || !id.as_bytes().windows(key.len()).any(|part| part == key)))
    .then_some(id)
}

fn delivery_host(host: &str) -> bool {
    // BFL rotates the region label. Match exactly one label in the documented
    // delivery namespace, not arbitrary bfl.ai hosts or lookalike domains.
    host.strip_prefix("delivery.")
        .and_then(|host| host.strip_suffix(".bfl.ai"))
        .is_some_and(|region| !region.is_empty() && !region.contains('.'))
}

impl Bfl {
    async fn download(&self, raw_url: &str) -> Result<Vec<u8>, EngineFailure> {
        let url = https_url(raw_url).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url.host_str().is_some_and(delivery_host) {
            return Err(failure(Outcome::MalformedReply));
        }
        // Signed delivery URLs do not need the key used for the API calls.
        let response = self
            .http
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if response.status() != StatusCode::OK {
            return Err(failure(Outcome::Unavailable));
        }
        bounded_bytes(response, MAX_IMAGE_BYTES)
            .await
            .map_err(failure)
    }

    async fn generate(
        &self,
        url: &str,
        body: &Value,
        mime: &str,
        credential: &EngineCredential,
        vendor_id: &mut Option<String>,
    ) -> Result<JobOutput, EngineFailure> {
        // The vault also permits BFL's EU endpoint for other models, but FLUX
        // 3.1 generation is only available on the global and US endpoints.
        if !https_url(url)
            .is_some_and(|url| matches!(url.host_str(), Some("api.bfl.ai" | "api.us.bfl.ai")))
        {
            return Err(scope_mismatch());
        }
        let reply = self
            .http
            .json(url, Some(body), credential, MAX_REPLY_BYTES, is_billing)
            .await?;
        let ticket: Ticket =
            serde_json::from_value(reply).map_err(|_| failure(Outcome::MalformedReply))?;
        *vendor_id = request_id(ticket.id, credential);

        let sample = loop {
            let reply = self
                .http
                .json(
                    &ticket.polling_url,
                    None,
                    credential,
                    MAX_REPLY_BYTES,
                    is_billing,
                )
                .await?;
            match reply["status"].as_str() {
                Some("Pending" | "Reasoning" | "Generating") => {
                    tokio::time::sleep(self.poll_interval).await
                }
                Some("Ready") => break reply,
                Some("Request Moderated" | "Content Moderated" | "Task not found") => {
                    return Err(failure(Outcome::Refused))
                }
                Some("Error") => return Err(failure(Outcome::Unavailable)),
                _ => return Err(failure(Outcome::MalformedReply)),
            }
        };
        let url = sample
            .pointer("/result/sample")
            .and_then(Value::as_str)
            .ok_or_else(|| failure(Outcome::MalformedReply))?;
        let bytes = self.download(url).await?;
        let image = decoded_image(mime, &bytes).ok_or_else(|| failure(Outcome::MalformedReply))?;
        Ok(JobOutput::Image(ImageOutput::new(vec![image])))
    }
}

#[async_trait]
impl Engine for Bfl {
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Image(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        let (body, mime) = generation(input)?;
        let mut vendor_id = None;
        let outcome = match &request.credential {
            Some(credential) => {
                self.generate(&request.url, &body, mime, credential, &mut vendor_id)
                    .await
            }
            None => Err(scope_mismatch()),
        };
        // BFL's cost field is credits (which can include discounts), not an
        // image count. Each successful generation is billed for one image.
        let measurements = outcome
            .is_ok()
            .then(|| vec![billed(MeasurementRole::OutputImage, Unit::Image, 1)]);
        let mut report = EngineReport::new(
            outcome,
            measurements,
            vendor_id,
            request.decoded_duration_ms,
        );
        report.selectors = price_selectors(Family::Bfl, &request.request.input, &request.terms);
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
