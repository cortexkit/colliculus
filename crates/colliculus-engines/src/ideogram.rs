//! Ideogram 4.6 prompt-to-image generation and area-based pricing.

use crate::{
    direct_image::{self, failure, ImageHttp},
    engine::{visual::invalid_request, Engine, EngineReport, EngineRequest},
    openai::common::Outcome,
    rows::Family,
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{ImageInput, JobInput},
};
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

const GENERATE_PATH: &str = "/image/generate/ideogram-4-6";
const RESULT_HOSTS: &[&str] = &["ideogram.ai"];
const MAX_PROMPT_CHARS: usize = 10_000;
const ONE_K_AREA: u32 = 1024 * 1024;
const TWO_K_AREA: u32 = 2048 * 2048;
const FOUR_K_AREA: u32 = 4096 * 4096;
const PNG: &str = "image/png";

#[derive(Default)]
pub(crate) struct Ideogram(ImageHttp);

impl Ideogram {
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

pub(crate) fn sizing(input: &ImageInput) -> Result<(&str, &str, &'static str), Refusal> {
    let quality = input.quality.as_deref().unwrap_or("medium");
    if !matches!(quality, "very_low" | "low" | "medium" | "high") {
        return Err(invalid_request("input.quality"));
    }
    if input.aspect_ratio.is_some() {
        return Err(invalid_request("input.aspect_ratio"));
    }
    if input.resolution.is_some() {
        return Err(invalid_request("input.resolution"));
    }
    let bad_size = || invalid_request("input.size");
    let size = input.size.as_deref().ok_or_else(bad_size)?;
    let band = match size {
        "auto" | "auto_2k" => "2k",
        "auto_4k" if quality != "very_low" => "4k",
        _ => {
            let (width, height) = size.split_once('x').ok_or_else(bad_size)?;
            let max_side = if quality == "very_low" { 4608 } else { 8192 };
            let width = side(width, max_side).ok_or_else(bad_size)?;
            let height = side(height, max_side).ok_or_else(bad_size)?;
            let area = width * height;
            if width.max(height) > 6 * width.min(height)
                || area > FOUR_K_AREA
                || (quality == "very_low" && area > TWO_K_AREA)
            {
                return Err(bad_size());
            }
            if area <= ONE_K_AREA {
                "1k"
            } else if area <= TWO_K_AREA {
                "2k"
            } else {
                "4k"
            }
        }
    };
    Ok((size, quality, band))
}

fn side(value: &str, max: u32) -> Option<u32> {
    if value.is_empty() || value.len() > 4 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = value.parse::<u32>().ok()?;
    ((256..=max).contains(&value) && value.is_multiple_of(32)).then_some(value)
}

fn billing_refusal(status: u16, body: &Value) -> bool {
    status == 402 && body["reject_reason"] == "insufficient_funds"
}

#[async_trait]
impl Engine for Ideogram {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Image(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        if input.prompt.trim().is_empty() || input.prompt.chars().count() > MAX_PROMPT_CHARS {
            return Err(invalid_request("input.prompt"));
        }
        let (size, quality, _) = sizing(input)?;
        if !matches!(input.format.as_deref(), None | Some(PNG)) {
            return Err(invalid_request("input.format"));
        }
        if input
            .references
            .as_ref()
            .is_some_and(|images| !images.is_empty())
        {
            return Err(invalid_request("input.references"));
        }
        let body = json!({
            "prompt": input.prompt, "size": size, "quality": quality, "async": true, "num_images": 1,
        });
        let mut vendor_id = None;
        let result = async {
            let base = request
                .url
                .strip_suffix(GENERATE_PATH)
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            let credential = request
                .credential
                .as_ref()
                .ok_or_else(direct_image::scope_mismatch)?;
            let ticket = self
                .0
                .reply(
                    Method::POST,
                    &request.url,
                    Some(&body),
                    credential,
                    200,
                    billing_refusal,
                )
                .await?;
            let id = direct_image::request_id(&ticket["generation_id"])
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            vendor_id = direct_image::retain_id(id, credential);
            let status_url = format!("{base}/generations/{id}");
            loop {
                let reply = self
                    .0
                    .reply(
                        Method::GET,
                        &status_url,
                        None,
                        credential,
                        200,
                        billing_refusal,
                    )
                    .await?;
                match reply["status"].as_str() {
                    Some("pending") => tokio::time::sleep(self.0.poll_interval).await,
                    Some("completed") => {
                        let data = reply["data"]
                            .as_array()
                            .ok_or_else(|| failure(Outcome::MalformedReply))?;
                        let [image] = data.as_slice() else {
                            return Err(failure(if data.is_empty() {
                                Outcome::EmptyResult
                            } else {
                                Outcome::MalformedReply
                            }));
                        };
                        match image["is_image_safe"].as_bool() {
                            Some(true) => {}
                            Some(false) => return Err(failure(Outcome::Refused)),
                            None => return Err(failure(Outcome::MalformedReply)),
                        }
                        let url = image["url"]
                            .as_str()
                            .ok_or_else(|| failure(Outcome::MalformedReply))?;
                        return self.0.download(url, PNG, RESULT_HOSTS).await;
                    }
                    Some("failed") => return Err(failure(Outcome::Refused)),
                    _ => return Err(failure(Outcome::MalformedReply)),
                }
            }
        }
        .await;
        Ok(direct_image::report(
            &request,
            Family::Ideogram,
            result,
            vendor_id,
        ))
    }
}

#[cfg(test)]
mod tests;
