//! Transport shared by direct image jobs with keyless asset URLs.

use crate::{
    engine::{
        http::{bounded_bytes, https_url},
        visual::billed,
        EngineCredential, EngineFailure, EngineReport, EngineRequest,
    },
    gemini::decoded_image,
    openai::common::{self, Outcome},
    rows::{price_selectors, Family},
};
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    jobs::{ImageOutput, JobOutput},
    objects::MediaValue,
    usage::{MeasurementRole, Unit},
};
use reqwest::{header::RETRY_AFTER, Client, Method, RequestBuilder, Response, Url};
use serde_json::Value;
use std::time::Duration;

const MAX_REPLY_BYTES: usize = 1024 * 1024;
const MAX_IMAGE_BYTES: usize = 32 * 1024 * 1024;
const FAILURE: &str = "image provider did not return usable output";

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
            client: common::client(),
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

    pub(crate) async fn reply(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
        expected_status: u16,
        billing_refusal: fn(u16, &Value) -> bool,
    ) -> Result<Value, EngineFailure> {
        let url = https_url(url).ok_or_else(scope_mismatch)?;
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(scope_mismatch());
        }
        let auth = common::auth_header(credential).map_err(|_| scope_mismatch())?;
        let mut builder = self
            .request(method, url)
            .header(&credential.auth.header, auth);
        if let Some(body) = body {
            builder = builder.json(body);
        }
        let response = builder
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if response.status().as_u16() != expected_status {
            return Err(classify(response, credential, billing_refusal).await);
        }
        let bytes = bounded_bytes(response, MAX_REPLY_BYTES)
            .await
            .map_err(failure)?;
        serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply))
    }

    pub(crate) async fn download(
        &self,
        raw: &str,
        mime: &str,
        result_hosts: &[&str],
    ) -> Result<MediaValue, EngineFailure> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url
            .host_str()
            .is_some_and(|host| result_hosts.contains(&host))
        {
            return Err(failure(Outcome::MalformedReply));
        }
        // Public or signed asset URLs never get the API credential.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if response.status().as_u16() != 200 {
            return Err(failure(Outcome::Unavailable));
        }
        let bytes = bounded_bytes(response, MAX_IMAGE_BYTES)
            .await
            .map_err(failure)?;
        if bytes.is_empty() {
            return Err(failure(Outcome::EmptyResult));
        }
        decoded_image(mime, &bytes).ok_or_else(|| failure(Outcome::MalformedReply))
    }
}

async fn classify(
    response: Response,
    credential: &EngineCredential,
    billing_refusal: fn(u16, &Value) -> bool,
) -> EngineFailure {
    let status = response.status().as_u16();
    let retry_after_ms = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(common::seconds_to_ms);
    let outcome = match status {
        429 => Outcome::RateLimited,
        408 => Outcome::Unavailable,
        400..=499 => {
            // Error envelopes can echo the text or the key. Use the body only
            // to classify the failure; never put its contents into the report.
            let body = bounded_bytes(response, MAX_REPLY_BYTES)
                .await
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or(Value::Null);
            if credential.invalid_key.matches(status, &body, false) {
                Outcome::CredentialInvalid
            } else if billing_refusal(status, &body) {
                Outcome::Billing
            } else {
                Outcome::Refused
            }
        }
        200..=299 => Outcome::MalformedReply,
        _ => Outcome::Unavailable,
    };
    common::failure(outcome, None, retry_after_ms, FAILURE)
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}

pub(crate) fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this image request".into(),
    ))
}

pub(crate) fn request_id(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| {
        !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    })
}

pub(crate) fn retain_id(id: &str, credential: &EngineCredential) -> Option<String> {
    let key = credential.expose();
    (key.is_empty() || !id.as_bytes().windows(key.len()).any(|part| part == key))
        .then(|| id.to_owned())
}

pub(crate) fn report(
    request: &EngineRequest,
    family: Family,
    result: Result<MediaValue, EngineFailure>,
    vendor_id: Option<String>,
) -> EngineReport {
    // Both endpoints produce one image for this request and bill per image.
    let measurements = result
        .is_ok()
        .then(|| vec![billed(MeasurementRole::OutputImage, Unit::Image, 1)]);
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
