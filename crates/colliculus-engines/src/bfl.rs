//! FLUX 3.1 text-to-image jobs on Black Forest Labs' polling API.

use crate::{
    direct_image::{failure, scope_mismatch, ImageHttp},
    engine::{
        common::{self, Outcome},
        http::{https_url, TEXT_BYTES},
        polled::{self, Miss, Reference},
        visual::{billed, decoded_image, invalid_request},
        Engine, EngineCredential, EngineFailure, EngineReport, EngineRequest,
    },
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{ImageInput, ImageOutput, JobInput, JobOutput},
    usage::{MeasurementRole, Unit},
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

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

fn delivery_host(host: &str) -> bool {
    // BFL rotates the region label. Match exactly one label in the documented
    // delivery namespace, not arbitrary bfl.ai hosts or lookalike domains.
    host.strip_prefix("delivery.")
        .and_then(|host| host.strip_suffix(".bfl.ai"))
        .is_some_and(|region| !region.is_empty() && !region.contains('.'))
}

impl Bfl {
    async fn start(
        &self,
        url: &str,
        body: &Value,
        credential: &EngineCredential,
    ) -> Result<Reference, EngineFailure> {
        // The vault also permits BFL's EU endpoint for other models, but FLUX
        // 3.1 generation is only available on the global and US endpoints.
        if !https_url(url)
            .is_some_and(|url| matches!(url.host_str(), Some("api.bfl.ai" | "api.us.bfl.ai")))
        {
            return Err(scope_mismatch());
        }
        let reply = self
            .http
            .json(url, Some(body), credential, TEXT_BYTES, is_billing)
            .await?;
        let ticket: Ticket =
            serde_json::from_value(reply).map_err(|_| failure(Outcome::MalformedReply))?;
        let id = common::safe_id(&ticket.id, credential.expose()).map(str::to_owned);
        Ok(Reference::new(id, ticket.polling_url))
    }

    async fn finish(
        &self,
        job: &Reference,
        mime: &str,
        credential: &EngineCredential,
        done: &mut bool,
    ) -> Result<JobOutput, EngineFailure> {
        let url = polled::until_over(
            self.poll_interval,
            polled::QUESTION,
            None,
            None,
            || {
                self.http
                    .json(&job.ask, None, credential, TEXT_BYTES, is_billing)
            },
            |reply: Value| match reply["status"].as_str() {
                Some("Pending" | "Reasoning" | "Generating") => Ok(None),
                Some("Ready") => {
                    let url = reply.pointer("/result/sample").and_then(Value::as_str);
                    let url = url.ok_or_else(|| failure(Outcome::MalformedReply))?;
                    Ok(Some(url.to_owned()))
                }
                Some("Request Moderated" | "Content Moderated" | "Task not found") => {
                    Err(Miss::over(failure(Outcome::Refused)))
                }
                Some("Error") => Err(Miss::over(failure(Outcome::Unavailable))),
                _ => Err(failure(Outcome::MalformedReply).into()),
            },
        )
        .await?;
        *done = true;
        let bytes = polled::answer(self.poll_interval, self.http.timeout, || {
            self.http.download_bytes(&url, delivery_host, failure)
        })
        .await?;
        let image = decoded_image(mime, &bytes).ok_or_else(|| failure(Outcome::MalformedReply))?;
        Ok(JobOutput::Image(ImageOutput::new(vec![image])))
    }
}

#[async_trait]
impl Engine for Bfl {
    fn time_limit(&self, _: &EngineRequest) -> Option<Duration> {
        Some(polled::IMAGE_LIMIT)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let JobInput::Image(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        let (body, mime) = generation(input)?;
        let mut vendor_id = None;
        let mut done = false;
        let outcome = async {
            let credential = request.credential.as_ref().ok_or_else(scope_mismatch)?;
            let vendor_job = request.vendor_job.as_ref();
            let job = match Reference::load(vendor_job, credential)? {
                Some(job) => job,
                None => self.start(&request.url, &body, credential).await?,
            };
            vendor_id.clone_from(&job.id);
            job.save(vendor_job, credential.expose());
            self.finish(&job, mime, credential, &mut done).await
        }
        .await;
        // BFL's cost field is credits (which can include discounts), not an
        // image count. Each finished generation is billed for one image, also if the
        // separate download fails.
        let measurements = done.then(|| vec![billed(MeasurementRole::OutputImage, Unit::Image, 1)]);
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
