//! Bria Fibo 2 prompt-to-image generation at the standard per-image rate.

use crate::{
    direct_image::{self, asset_failure as failure, ImageHttp},
    engine::{
        common::Outcome,
        polled::{self, Miss, Reference},
        visual::invalid_request,
        Engine, EngineReport, EngineRequest,
    },
    rows::Family,
};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, jobs::JobInput};
use reqwest::StatusCode;
use serde_json::{json, Value};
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

    fn time_limit(&self, _: &EngineRequest) -> Option<Duration> {
        Some(polled::IMAGE_LIMIT)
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
        let mut done = false;
        let result = async {
            let credential = request
                .credential
                .as_ref()
                .ok_or_else(direct_image::scope_mismatch)?;
            // Bria documents no answer for an account without credit.
            let never_billing: fn(u16, &Value) -> bool = |_, _| false;
            let malformed = || failure(Outcome::MalformedReply);
            let vendor_job = request.vendor_job.as_ref();
            let job = match Reference::load(vendor_job, credential)? {
                Some(job) => job,
                None => {
                    let ticket = self
                        .0
                        .reply(
                            &request.url,
                            Some(&body),
                            credential,
                            StatusCode::ACCEPTED,
                            never_billing,
                        )
                        .await?;
                    let id = direct_image::request_id(&ticket["request_id"], credential)
                        .ok_or_else(malformed)?;
                    let status_url = ticket["status_url"].as_str().ok_or_else(malformed)?;
                    Reference::new(id, status_url.into())
                }
            };
            vendor_id.clone_from(&job.id);
            job.save(vendor_job, credential.expose());
            let image_url = polled::until_over(
                self.0.poll_interval,
                polled::QUESTION,
                None,
                None,
                || {
                    self.0
                        .reply(&job.ask, None, credential, StatusCode::OK, never_billing)
                },
                |reply: Value| match reply["status"].as_str() {
                    Some("IN_PROGRESS") => Ok(None),
                    Some("COMPLETED") => {
                        let url = reply.pointer("/result/image_url").and_then(Value::as_str);
                        Ok(Some(url.ok_or_else(malformed)?.to_owned()))
                    }
                    Some("ERROR" | "UNKNOWN") => Err(Miss::over(failure(Outcome::Refused))),
                    _ => Err(malformed().into()),
                },
            )
            .await?;
            done = true;
            polled::answer(self.0.poll_interval, self.0.timeout, || {
                self.0.download(&image_url, mime, RESULT_HOSTS)
            })
            .await
        }
        .await;
        Ok(direct_image::report(
            &request,
            Family::Bria,
            done,
            result,
            vendor_id,
        ))
    }
}

#[cfg(test)]
mod tests;
