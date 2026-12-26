//! Polling and keyless output downloads for directly hosted video jobs.

mod ltx;
mod runway;
mod transport;

pub(crate) use ltx::resolution as ltx_resolution;

use crate::{
    engine::{
        common::{self, Outcome},
        http::{self, https_url},
        polled::{self, Reference},
        visual::invalid_request,
        CancelSlot, Engine, EngineCredential, EngineFailure, EngineReport, EngineRequest,
        VendorJob,
    },
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::{Client, Method, Url};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

#[derive(Clone, Copy)]
enum Vendor {
    Runway,
    Ltx,
}

impl Vendor {
    fn failure(self, outcome: Outcome, retry_after_ms: Option<u64>) -> EngineFailure {
        let message = match self {
            Self::Runway => "Runway did not return usable video",
            Self::Ltx => "LTX did not return usable video",
        };
        common::failure(outcome, None, retry_after_ms, message)
    }

    fn family(self) -> Family {
        match self {
            Self::Runway => Family::Runway,
            Self::Ltx => Family::Ltx,
        }
    }

    fn poll_url(self, mut url: Url, id: &str) -> Option<Url> {
        url.set_query(None);
        url.set_fragment(None);
        let mut path = url.path_segments_mut().ok()?;
        path.pop_if_empty();
        if matches!(self, Self::Runway) {
            path.pop().push("tasks");
        }
        path.push(id);
        drop(path);
        Some(url)
    }
}

#[derive(Clone)]
pub(crate) struct DirectVideo {
    vendor: Vendor,
    client: Client,
    timeout: Duration,
    poll_interval: Duration,
    #[cfg(test)]
    mock_origin: Option<Url>,
}

impl DirectVideo {
    pub(crate) fn runway(timeout: Duration) -> Self {
        Self::new(Vendor::Runway, timeout)
    }

    pub(crate) fn ltx(timeout: Duration) -> Self {
        Self::new(Vendor::Ltx, timeout)
    }

    fn new(vendor: Vendor, timeout: Duration) -> Self {
        Self {
            vendor,
            client: http::client(),
            timeout,
            poll_interval: Duration::from_secs(5),
            #[cfg(test)]
            mock_origin: None,
        }
    }

    async fn start(
        &self,
        raw: &str,
        body: &Value,
        credential: &EngineCredential,
    ) -> Result<Reference, EngineFailure> {
        let malformed = || self.vendor.failure(Outcome::MalformedReply, None);
        let url = https_url(raw).ok_or_else(scope_mismatch)?;
        let ticket = self
            .reply(Method::POST, &url, Some(body), credential)
            .await?;
        // Keep only an opaque path segment, never a URL or text echoed by the vendor.
        let id = ticket["id"]
            .as_str()
            .and_then(|id| common::safe_id(id, credential.expose()))
            .ok_or_else(malformed)?
            .to_owned();
        let poll_url = self.vendor.poll_url(url, &id).ok_or_else(malformed)?;
        Ok(Reference::new(id, poll_url.into()))
    }

    async fn poll(
        &self,
        raw: &str,
        body: &Value,
        credential: Arc<EngineCredential>,
        vendor_job: Option<&VendorJob>,
        cancel: &CancelSlot,
        vendor_id: &mut Option<String>,
    ) -> Result<Value, EngineFailure> {
        let saved = Reference::load(vendor_job, &credential)?;
        let is_new = saved.is_none();
        let job = match saved {
            Some(job) => job,
            None => self.start(raw, body, &credential).await?,
        };
        vendor_id.clone_from(&job.id);
        let url = https_url(&job.ask).ok_or_else(scope_mismatch)?;
        if matches!(self.vendor, Vendor::Runway) {
            let adapter = self.clone();
            let url = url.clone();
            let credential = credential.clone();
            cancel.register(async move { adapter.cancel(&url, &credential).await });
        }
        job.save(vendor_job, credential.expose());
        if is_new {
            tokio::time::sleep(self.poll_interval).await;
        }
        polled::until_over(
            self.poll_interval,
            polled::QUESTION,
            Some(cancel),
            None,
            || self.reply(Method::GET, &url, None, &credential),
            |reply: Value| {
                let is_completed = match self.vendor {
                    Vendor::Runway => runway::completed(self.vendor, &reply),
                    Vendor::Ltx => ltx::completed(self.vendor, &reply),
                }?;
                Ok(is_completed.then_some(reply))
            },
        )
        .await
    }
}

fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this video request".into(),
    ))
}

#[async_trait]
impl Engine for DirectVideo {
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
        let body = match self.vendor {
            Vendor::Runway => runway::body(input),
            Vendor::Ltx => ltx::body(input),
        }?;
        let credential = request.credential.ok_or_else(|| {
            Refusal::new(
                "credential_scope_mismatch".into(),
                "video generation requires a scoped credential".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )
        })?;
        let mut vendor_id = None;
        let mut measurement = None;
        let outcome = async {
            let reply = self
                .poll(
                    &request.url,
                    &body,
                    Arc::new(credential),
                    request.vendor_job.as_ref(),
                    cancel,
                    &mut vendor_id,
                )
                .await?;
            // Generation can be billed even if the separate download fails.
            let url = match self.vendor {
                Vendor::Runway => {
                    measurement = runway::measurement(&reply);
                    reply.pointer("/output/0")
                }
                Vendor::Ltx => {
                    measurement = Some(ltx::measurement(input.duration_s));
                    reply.pointer("/result/video_url")
                }
            }
            .and_then(Value::as_str)
            .ok_or_else(|| self.vendor.failure(Outcome::MalformedReply, None))?;
            let output =
                polled::answer(self.poll_interval, self.timeout, || self.download(url)).await?;
            if let JobOutput::Video(video) = &output {
                if let Some(duration_ms) = video.video.duration_ms {
                    match self.vendor {
                        Vendor::Runway if measurement.is_none() => {
                            measurement = Some(Measurement::new(
                                MeasurementRole::OutputVideo,
                                Unit::Second,
                                format!("{}.{:03}", duration_ms / 1000, duration_ms % 1000),
                                Measure::Observed,
                                Source::ProviderMeasured,
                            ));
                        }
                        Vendor::Ltx => tracing::info!(
                            duration_ms,
                            requested_duration_s = input.duration_s,
                            "LTX output duration"
                        ),
                        _ => {}
                    }
                }
            }
            Ok(output)
        }
        .await;
        let mut report = EngineReport::new(
            outcome,
            measurement.map(|value| vec![value]),
            vendor_id,
            request.decoded_duration_ms,
        );
        report.selectors =
            price_selectors(self.vendor.family(), &request.request.input, &request.terms);
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
