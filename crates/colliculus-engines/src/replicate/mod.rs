//! Replicate's predictions API and official model adapters.

mod prediction;

use crate::{
    engine::{
        common::Outcome,
        http, polled,
        visual::{billed, invalid_request, video_output},
        CancelSlot, Engine, EngineReport, EngineRequest,
    },
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, VideoInput},
    usage::{MeasurementRole, Unit},
};
use reqwest::{Client, Method, RequestBuilder, Url};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[derive(Clone)]
pub struct Replicate {
    client: Client,
    timeout: Duration,
    poll_interval: Duration,
    #[cfg(test)]
    mock_origin: Option<Url>,
}

impl Default for Replicate {
    fn default() -> Self {
        Self::new()
    }
}

impl Replicate {
    pub fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(1),
            #[cfg(test)]
            mock_origin: None,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        // Check the production URL before routing test traffic to a loopback fake.
        #[cfg(test)]
        let url = match &self.mock_origin {
            Some(origin) => {
                let mut local = origin.clone();
                local.set_path(url.path());
                local.set_query(url.query());
                local
            }
            None => url,
        };
        self.client.request(method, url).timeout(self.timeout)
    }
}

pub(crate) fn wan_resolution(input: &VideoInput) -> &str {
    input.resolution.as_deref().unwrap_or("480p")
}

fn wan(input: &VideoInput) -> Result<Value, Refusal> {
    let resolution = wan_resolution(input);
    if !matches!(resolution, "480p" | "720p") {
        return Err(invalid_request("input.resolution"));
    }
    let ratio = input.aspect_ratio.as_deref().unwrap_or("16:9");
    if !matches!(ratio, "16:9" | "9:16") {
        return Err(invalid_request("input.aspect_ratio"));
    }
    if input.audio == Some(true) {
        return Err(invalid_request("input.audio"));
    }
    if !matches!(input.format.as_deref(), None | Some("video/mp4")) {
        return Err(invalid_request("input.format"));
    }
    if input
        .references
        .as_ref()
        .is_some_and(|references| !references.is_empty())
    {
        return Err(invalid_request("input.references"));
    }
    // At Wan's default frame rate, the first frame is at time zero.
    Ok(json!({"input": {
        "prompt": input.prompt, "num_frames": input.duration_s * 16 + 1,
        "resolution": resolution, "aspect_ratio": ratio,
    }}))
}

#[async_trait]
impl Engine for Replicate {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    fn time_limit(&self, _: &EngineRequest) -> Option<Duration> {
        Some(polled::VIDEO_LIMIT)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.run_with_cancel(request, &CancelSlot::default()).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let JobInput::Video(input) = &request.request.input else {
            return Err(invalid_request("input"));
        };
        let body = wan(input)?;
        let credential = request.credential.ok_or_else(|| {
            Refusal::new(
                "credential_scope_mismatch".into(),
                "Replicate requires a scoped credential".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )
        })?;
        let mut vendor_id = None;
        let mut done = false;
        let outcome = async {
            let url = self
                .predict(
                    &request.url,
                    &body,
                    Arc::new(credential),
                    request.vendor_job.as_ref(),
                    cancel,
                    &mut vendor_id,
                )
                .await?;
            // The generation is billed even if the separate download fails.
            done = true;
            let bytes =
                polled::answer(self.poll_interval, self.timeout, || self.download(&url)).await?;
            video_output(&bytes).ok_or_else(|| prediction::failure(Outcome::MalformedReply))
        }
        .await;
        let measurements =
            done.then(|| vec![billed(MeasurementRole::OutputVideo, Unit::new("video"), 1)]);
        let mut report = EngineReport::new(
            outcome,
            measurements,
            vendor_id,
            request.decoded_duration_ms,
        );
        report.selectors =
            price_selectors(Family::Replicate, &request.request.input, &request.terms);
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
