use super::{ltx, scope_mismatch, DirectVideo, Vendor};
use crate::engine::{
    common::{self, Outcome},
    http::{self, bounded_bytes, https_url, ERROR_BYTES, TEXT_BYTES, VIDEO_BYTES},
    polled::Miss,
    visual::video_output,
    CancelError, EngineCredential,
};
use cortexkit_role_media::jobs::JobOutput;
use reqwest::{Method, RequestBuilder, Response, Url};
use serde_json::Value;

const RUNWAY_RESULT_HOST: &str = "dnznrvs05pmza.cloudfront.net";
const LTX_RESULT_HOST: &str = "storage.googleapis.com";

impl DirectVideo {
    fn request(&self, method: Method, url: &Url) -> RequestBuilder {
        let target = url.clone();
        #[cfg(test)]
        let target = if let Some(mut local) = self.mock_origin.clone() {
            local.set_path(target.path());
            local.set_query(target.query());
            local
        } else {
            target
        };
        self.client.request(method, target).timeout(self.timeout)
    }

    async fn send(
        &self,
        method: Method,
        url: &Url,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Response, CancelError> {
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(CancelError::Refused);
        }
        let auth = common::auth_header(credential).map_err(|_| CancelError::Refused)?;
        let mut builder = self
            .request(method, url)
            .header(&credential.auth.header, auth);
        if matches!(self.vendor, Vendor::Runway) {
            builder = builder.header("X-Runway-Version", "2024-11-06");
        }
        if let Some(body) = body {
            builder = builder.json(body);
        }
        builder
            .send()
            .await
            .map_err(|error| CancelError::Unavailable(crate::tls::fault(&error)))
    }

    pub(super) async fn reply(
        &self,
        method: Method,
        url: &Url,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Value, Miss> {
        let response = self
            .send(method, url, body, credential)
            .await
            .map_err(|err| match err {
                CancelError::Refused => Miss::from(scope_mismatch()),
                _ => Miss::lost(self.vendor.failure(Outcome::Unavailable, None)),
            })?;
        let status = response.status();
        if status.is_success() {
            let bytes = bounded_bytes(response, TEXT_BYTES)
                .await
                .map_err(|outcome| {
                    Miss::from_body(outcome, |outcome| self.vendor.failure(outcome, None))
                })?;
            return serde_json::from_slice(&bytes)
                .map_err(|_| self.vendor.failure(Outcome::MalformedReply, None).into());
        }

        let headers = response.headers().clone();
        // Only its codes are looked at: an error's text can repeat what was submitted.
        let evidence = bounded_bytes(response, ERROR_BYTES)
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or(Value::Null);
        let outcome = if credential
            .invalid_key
            .matches(status.as_u16(), &evidence, false)
        {
            Outcome::CredentialInvalid
        } else if matches!(self.vendor, Vendor::Ltx) && ltx::is_billing(&evidence) {
            Outcome::Billing
        } else if status.as_u16() == 429 {
            Outcome::RateLimited
        } else if status.is_server_error() {
            Outcome::Unavailable
        } else {
            Outcome::Refused
        };
        let failure = self.vendor.failure(outcome, http::retry_after_ms(&headers));
        Err(Miss::from_status(status, &headers, failure))
    }

    pub(super) async fn cancel(
        &self,
        url: &Url,
        credential: &EngineCredential,
    ) -> Result<(), CancelError> {
        let response = self.send(Method::DELETE, url, None, credential).await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(CancelError::Status(response.status().as_u16()))
        }
    }

    pub(super) async fn download(&self, raw: &str) -> Result<JobOutput, Miss> {
        let malformed = || self.vendor.failure(Outcome::MalformedReply, None);
        let url = https_url(raw).ok_or_else(malformed)?;
        let result_host = match self.vendor {
            Vendor::Runway => RUNWAY_RESULT_HOST,
            Vendor::Ltx => LTX_RESULT_HOST,
        };
        if url.host_str() != Some(result_host) {
            return Err(malformed().into());
        }
        // Presigned output URLs authorize the download without the API key.
        let response = self
            .request(Method::GET, &url)
            .send()
            .await
            .map_err(|_| Miss::lost(self.vendor.failure(Outcome::Unavailable, None)))?;
        if !response.status().is_success() {
            return Err(Miss::from_status(
                response.status(),
                response.headers(),
                self.vendor.failure(Outcome::Refused, None),
            ));
        }
        let bytes = bounded_bytes(response, VIDEO_BYTES)
            .await
            .map_err(|outcome| {
                Miss::from_body(outcome, |outcome| self.vendor.failure(outcome, None))
            })?;
        video_output(&bytes).ok_or_else(|| malformed().into())
    }
}
