//! fal's queue transport and the models that use it.

mod generate;
mod media;
mod queue;
mod speech;
pub(crate) use generate::flux_resolution;

use crate::engine::{common, http, polled, CancelSlot, Engine, EngineReport, EngineRequest};
use async_trait::async_trait;
use cortexkit_role_media::{errors::Refusal, jobs::JobInput};
use reqwest::{Client, Method, RequestBuilder, Url};
use std::time::Duration;

#[derive(Clone)]
pub struct Fal {
    client: Client,
    timeout: Duration,
    poll_interval: Duration,
    start_image: bool,
    #[cfg(any(test, feature = "test-fakes"))]
    mock_origin: Option<Url>,
}

impl Default for Fal {
    fn default() -> Self {
        Self::new()
    }
}

impl Fal {
    pub fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(1),
            start_image: false,
            #[cfg(any(test, feature = "test-fakes"))]
            mock_origin: None,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub(crate) fn with_start_image(mut self, required: bool) -> Self {
        self.start_image = required;
        self
    }

    #[cfg(feature = "test-fakes")]
    pub fn mock_for_row(row: &crate::rows::EngineRow, origin: &str) -> Self {
        let origin = Url::parse(origin).expect("loopback test server URL");
        assert_eq!(origin.host_str(), Some("127.0.0.1"));
        Self {
            mock_origin: Some(origin),
            poll_interval: Duration::from_millis(10),
            ..Self::new().with_start_image(row.video_reference_count == Some(1))
        }
    }

    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        // Check the production URL before routing test traffic to a loopback fake.
        #[cfg(any(test, feature = "test-fakes"))]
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

#[async_trait]
impl Engine for Fal {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        match request.request.input {
            JobInput::Image(_) => Some(polled::IMAGE_LIMIT),
            JobInput::Video(_) => Some(polled::VIDEO_LIMIT),
            _ => None,
        }
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.run_with_cancel(request, &CancelSlot::default()).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        match request.request.input {
            JobInput::Synthesize(_) => self.synthesize(request, cancel).await,
            JobInput::Image(_) | JobInput::Video(_) => self.generate(request, cancel).await,
            _ => Err(common::invalid_input()),
        }
    }
}

#[cfg(test)]
mod tests;
