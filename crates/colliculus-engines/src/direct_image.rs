//! Transport shared by direct image jobs.

use crate::{
    engine::{
        common::{self, Outcome},
        http::{self, bounded_bytes, https_url, ERROR_BYTES, IMAGE_BYTES, TEXT_BYTES},
        polled::Miss,
        visual::{billed, decoded_image},
        EngineCredential, EngineFailure, EngineReport, EngineRequest,
    },
    rows::{price_selectors, Family},
};
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    jobs::{ImageOutput, JobOutput},
    objects::MediaValue,
    usage::{MeasurementRole, Unit},
};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, Url};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Copy)]
enum ReplyContract {
    BflRecraft,
    BriaIdeogram,
}

impl ReplyContract {
    fn message(self) -> &'static str {
        match self {
            Self::BflRecraft => "image provider did not return a usable reply",
            Self::BriaIdeogram => "image provider did not return usable output",
        }
    }

    fn failure(self, outcome: Outcome) -> EngineFailure {
        common::failure(outcome, None, None, self.message())
    }
}

pub(crate) struct ImageHttp {
    client: Client,
    pub(crate) timeout: Duration,
    pub(crate) poll_interval: Duration,
    #[cfg(test)]
    pub(crate) mock_origin: Option<Url>,
}

impl Default for ImageHttp {
    fn default() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(1),
            #[cfg(test)]
            mock_origin: None,
        }
    }
}

impl ImageHttp {
    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        // Check the production URL before routing test traffic to loopback.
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

    pub(crate) async fn json(
        &self,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
        cap: usize,
        billing_refusal: fn(u16, &Value) -> bool,
    ) -> Result<Value, Miss> {
        self.request_json(
            url,
            body,
            credential,
            ReplyContract::BflRecraft,
            (StatusCode::OK, cap),
            billing_refusal,
        )
        .await
    }

    pub(crate) async fn reply(
        &self,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
        expected: StatusCode,
        billing_refusal: fn(u16, &Value) -> bool,
    ) -> Result<Value, Miss> {
        self.request_json(
            url,
            body,
            credential,
            ReplyContract::BriaIdeogram,
            (expected, TEXT_BYTES),
            billing_refusal,
        )
        .await
    }

    async fn request_json(
        &self,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
        contract: ReplyContract,
        (expected, cap): (StatusCode, usize),
        billing_refusal: fn(u16, &Value) -> bool,
    ) -> Result<Value, Miss> {
        let url = https_url(url).ok_or_else(scope_mismatch)?;
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(scope_mismatch().into());
        }
        let auth = common::auth_header(credential).map_err(|_| scope_mismatch())?;
        let builder = match body {
            Some(body) => self.request(Method::POST, url).json(body),
            None => self.request(Method::GET, url),
        };
        let response = builder
            .header(&credential.auth.header, auth)
            .send()
            .await
            .map_err(|_| Miss::lost(contract.failure(Outcome::Unavailable)))?;
        if response.status() != expected {
            return Err(classify(response, credential, contract, billing_refusal).await);
        }
        let bytes = bounded_bytes(response, cap)
            .await
            .map_err(|outcome| Miss::from_body(outcome, |outcome| contract.failure(outcome)))?;
        serde_json::from_slice(&bytes).map_err(|_| contract.failure(Outcome::MalformedReply).into())
    }

    pub(crate) async fn download(
        &self,
        raw: &str,
        mime: &str,
        result_hosts: &[&str],
    ) -> Result<MediaValue, Miss> {
        let failure = asset_failure;
        let bytes = self
            .download_bytes(raw, |host| result_hosts.contains(&host), failure)
            .await?;
        if bytes.is_empty() {
            return Err(failure(Outcome::EmptyResult).into());
        }
        decoded_image(mime, &bytes).ok_or_else(|| failure(Outcome::MalformedReply).into())
    }

    pub(crate) async fn download_bytes(
        &self,
        raw: &str,
        allows_host: impl FnOnce(&str) -> bool,
        failure: fn(Outcome) -> EngineFailure,
    ) -> Result<Vec<u8>, Miss> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url.host_str().is_some_and(allows_host) {
            return Err(failure(Outcome::MalformedReply).into());
        }
        // Public or signed asset URLs never get the API credential.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| Miss::lost(failure(Outcome::Unavailable)))?;
        if response.status() != StatusCode::OK {
            return Err(Miss::from_status(
                response.status(),
                response.headers(),
                failure(Outcome::Unavailable),
            ));
        }
        bounded_bytes(response, IMAGE_BYTES)
            .await
            .map_err(|outcome| Miss::from_body(outcome, failure))
    }
}

async fn classify(
    response: Response,
    credential: &EngineCredential,
    contract: ReplyContract,
    billing_refusal: fn(u16, &Value) -> bool,
) -> Miss {
    let answered = response.status();
    let headers = response.headers().clone();
    let status = answered.as_u16();
    let outcome = match status {
        429 => Outcome::RateLimited,
        408 => Outcome::Unavailable,
        400..=499 => {
            // Error envelopes can echo the text or the key. Use the body only
            // to classify the failure; never put its contents into the report.
            let body = bounded_bytes(response, ERROR_BYTES)
                .await
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or(Value::Null);
            let invalid = credential.invalid_key.matches(status, &body, false);
            let billing = billing_refusal(status, &body);
            // Keep each vendor's classification when its billing evidence
            // and the configured invalid-key rule match the same response.
            match (invalid, billing) {
                (true, false) => Outcome::CredentialInvalid,
                (true, true) if matches!(contract, ReplyContract::BriaIdeogram) => {
                    Outcome::CredentialInvalid
                }
                (_, true) => Outcome::Billing,
                _ => Outcome::Refused,
            }
        }
        200..=299 => Outcome::MalformedReply,
        _ => Outcome::Unavailable,
    };
    let retry_after_ms = http::retry_after_ms(&headers);
    let code = common::unauthorized(status, &outcome);
    let failure = common::failure(outcome, code, retry_after_ms, contract.message());
    Miss::from_status(answered, &headers, failure)
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    ReplyContract::BflRecraft.failure(outcome)
}

pub(crate) fn asset_failure(outcome: Outcome) -> EngineFailure {
    ReplyContract::BriaIdeogram.failure(outcome)
}

pub(crate) fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this image request".into(),
    ))
}

pub(crate) fn request_id(value: &Value, credential: &EngineCredential) -> Option<String> {
    let id = common::safe_id(value.as_str()?, credential.expose())?;
    Some(id.to_owned())
}

/// `done` if the provider said that the image was made.
pub(crate) fn report(
    request: &EngineRequest,
    family: Family,
    done: bool,
    result: Result<MediaValue, EngineFailure>,
    vendor_id: Option<String>,
) -> EngineReport {
    // Both endpoints produce one image for this request and bill per image, also if
    // the separate download fails.
    let measurements = done.then(|| vec![billed(MeasurementRole::OutputImage, Unit::Image, 1)]);
    let mut report = EngineReport::new(
        result.map(|image| JobOutput::Image(ImageOutput::new(vec![image]))),
        measurements,
        vendor_id,
        request.decoded_duration_ms,
    );
    report.selectors = price_selectors(family, &request.request.input, &request.terms);
    report
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
pub(crate) mod vendor_tests;
