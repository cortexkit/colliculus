//! Bria Fibo 2 prompt-to-image generation at the standard per-image rate.

use crate::{
    direct_image::{self, failure, ImageHttp},
    engine::{visual::invalid_request, Engine, EngineReport, EngineRequest},
    openai::common::Outcome,
    rows::Family,
};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, jobs::JobInput};
use reqwest::Method;
use serde_json::json;
use std::time::Duration;

const RESULT_HOSTS: &[&str] = &["bria-datasets.s3.us-east-1.amazonaws.com"];
const ASPECT_RATIOS: &[&str] = &[
    "1:1", "2:3", "3:2", "3:4", "4:3", "4:5", "5:4", "9:16", "16:9", "16:10", "10:16", "2:1",
    "1:2", "21:9", "9:21", "3:1", "1:3", "4:1", "1:4", "5:1", "1:5",
];

#[derive(Default)]
pub(crate) struct Bria(ImageHttp);

impl Bria {
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Bria {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Image(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        if input.prompt.trim().is_empty() {
            return Err(invalid_request("input.prompt"));
        }
        if input.size.is_some() {
            return Err(invalid_request("input.size"));
        }
        let ratio = input
            .aspect_ratio
            .as_deref()
            .filter(|ratio| ASPECT_RATIOS.contains(ratio))
            .ok_or_else(|| invalid_request("input.aspect_ratio"))?;
        // The 4MP option is not Fibo 2 and is not covered by this model's rate.
        if !matches!(input.resolution.as_deref(), None | Some("1MP")) {
            return Err(invalid_request("input.resolution"));
        }
        if input.quality.is_some() {
            return Err(invalid_request("input.quality"));
        }
        if input
            .references
            .as_ref()
            .is_some_and(|images| !images.is_empty())
        {
            return Err(invalid_request("input.references"));
        }
        let (format, mime) = match input.format.as_deref() {
            None | Some("image/png") => ("png", "image/png"),
            Some("image/jpeg") => ("jpeg", "image/jpeg"),
            _ => return Err(invalid_request("input.format")),
        };
        let body = json!({
            "prompt": input.prompt, "aspect_ratio": ratio, "resolution": "1MP",
            "output_type": format, "sync": false,
        });
        let mut vendor_id = None;
        let result = async {
            let credential = request
                .credential
                .as_ref()
                .ok_or_else(direct_image::scope_mismatch)?;
            let never_billing = |_, _: &serde_json::Value| false;
            let ticket = self
                .0
                .reply(
                    Method::POST,
                    &request.url,
                    Some(&body),
                    credential,
                    202,
                    never_billing,
                )
                .await?;
            let id = direct_image::request_id(&ticket["request_id"])
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            vendor_id = direct_image::retain_id(id, credential);
            let status_url = ticket["status_url"]
                .as_str()
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            loop {
                let reply = self
                    .0
                    .reply(
                        Method::GET,
                        status_url,
                        None,
                        credential,
                        200,
                        never_billing,
                    )
                    .await?;
                match reply["status"].as_str() {
                    Some("IN_PROGRESS") => tokio::time::sleep(self.0.poll_interval).await,
                    Some("COMPLETED") => {
                        let url = reply
                            .pointer("/result/image_url")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| failure(Outcome::MalformedReply))?;
                        return self.0.download(url, mime, RESULT_HOSTS).await;
                    }
                    Some("ERROR" | "UNKNOWN") => return Err(failure(Outcome::Refused)),
                    _ => return Err(failure(Outcome::MalformedReply)),
                }
            }
        }
        .await;
        Ok(direct_image::report(
            &request,
            Family::Bria,
            result,
            vendor_id,
        ))
    }
}

#[cfg(test)]
mod tests;
