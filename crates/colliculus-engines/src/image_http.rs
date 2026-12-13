use crate::{
    engine::{
        http::{bounded_bytes, https_url},
        EngineCredential, EngineFailure,
    },
    openai::common::{self, Outcome},
};
use cortexkit_role_media::errors::{Failure, RefusalClass};
use reqwest::{header::RETRY_AFTER, Client, Method, RequestBuilder, StatusCode, Url};
use serde_json::Value;
use std::time::Duration;

const MAX_ERROR_BYTES: usize = 64 * 1024;
pub(crate) const MAX_IMAGE_BYTES: usize = 32 * 1024 * 1024;

pub(crate) struct ImageHttp {
    client: Client,
    pub(crate) timeout: Duration,
    #[cfg(test)]
    pub(crate) mock_origin: Option<Url>,
}

impl Default for ImageHttp {
    fn default() -> Self {
        Self {
            client: common::client(),
            timeout: Duration::from_secs(300),
            #[cfg(test)]
            mock_origin: None,
        }
    }
}

impl ImageHttp {
    pub(crate) fn request(&self, method: Method, url: Url) -> RequestBuilder {
        // Check the vendor URL before substituting the loopback address in tests.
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
        raw_url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
        cap: usize,
        is_billing: fn(u16, &Value) -> bool,
    ) -> Result<Value, EngineFailure> {
        let url = https_url(raw_url).ok_or_else(scope_mismatch)?;
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(scope_mismatch());
        }
        let auth = common::auth_header(credential).map_err(|_| scope_mismatch())?;
        let request = match body {
            Some(body) => self.request(Method::POST, url).json(body),
            None => self.request(Method::GET, url),
        };
        let response = request
            .header(&credential.auth.header, auth)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        let status = response.status();
        if status == StatusCode::OK {
            let bytes = bounded_bytes(response, cap).await.map_err(failure)?;
            return serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply));
        }

        let retry = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(common::seconds_to_ms);
        let outcome = match status.as_u16() {
            429 => Outcome::RateLimited,
            408 => Outcome::Unavailable,
            status @ 400..=499 => {
                // The error body can echo the prompt or credential. Use it
                // only to recognize billing errors or the vault's invalid-key rule.
                let body = bounded_bytes(response, MAX_ERROR_BYTES)
                    .await
                    .ok()
                    .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                    .unwrap_or(Value::Null);
                if is_billing(status, &body) {
                    Outcome::Billing
                } else if credential.invalid_key.matches(status, &body, false) {
                    Outcome::CredentialInvalid
                } else {
                    Outcome::Refused
                }
            }
            200..=299 => Outcome::MalformedReply,
            _ => Outcome::Unavailable,
        };
        Err(common::failure(outcome, None, retry, FAILURE))
    }
}

const FAILURE: &str = "image provider did not return a usable reply";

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

#[cfg(test)]
pub(crate) mod tests;
