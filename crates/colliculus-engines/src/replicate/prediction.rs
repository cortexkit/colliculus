use super::Replicate;
use crate::{
    engine::{
        http::{bounded_bytes, https_url},
        CancelError, CancelSlot, EngineCredential, EngineFailure,
    },
    openai::common::{self, Outcome},
};
use cortexkit_role_media::errors::{Failure, RefusalClass};
use reqwest::{header::RETRY_AFTER, Method, Response};
use serde_json::Value;
use std::sync::Arc;

const FAILURE: &str = "Replicate did not return usable video";
const MAX_REPLY_BYTES: usize = 1024 * 1024;
const MAX_VIDEO_BYTES: usize = 128 * 1024 * 1024;
const DELIVERY_HOST: &str = "replicate.delivery";

impl Replicate {
    async fn send(
        &self,
        method: Method,
        raw: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Response, CancelError> {
        let url = https_url(raw).ok_or(CancelError::Refused)?;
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
        if let Some(body) = body {
            builder = builder.json(body);
        }
        builder
            .send()
            .await
            .map_err(|error| CancelError::Unavailable(crate::tls::fault(&error)))
    }

    async fn reply(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Value, EngineFailure> {
        let response =
            self.send(method, url, body, credential)
                .await
                .map_err(|error| match error {
                    CancelError::Refused => EngineFailure::Passthrough(Failure::new(
                        "credential_scope_mismatch".into(),
                        RefusalClass::Permanent,
                        "credential scope does not permit this Replicate request".into(),
                    )),
                    _ => failure(Outcome::Unavailable),
                })?;
        let status = response.status();
        if !status.is_success() {
            // Status only: Replicate's error bodies can echo request text.
            tracing::warn!(status = status.as_u16(), "Replicate refused the request");
            let hint = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(common::seconds_to_ms);
            let outcome = match status.as_u16() {
                401 => {
                    // The vault can require structured evidence besides the status.
                    // Never retain the vendor's error text in the report.
                    let body = bounded_bytes(response, MAX_REPLY_BYTES)
                        .await
                        .ok()
                        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                        .unwrap_or(Value::Null);
                    if credential.invalid_key.matches(401, &body, false) {
                        Outcome::CredentialInvalid
                    } else {
                        Outcome::Refused
                    }
                }
                429 => Outcome::RateLimited,
                // A live create on an account with no prepaid credit answered 402
                // (14 Dec 2026); Replicate's docs name no status for it.
                402 => Outcome::Billing,
                _ => Outcome::Refused,
            };
            return Err(common::failure(outcome, None, hint, FAILURE));
        }
        let bytes = bounded_bytes(response, MAX_REPLY_BYTES)
            .await
            .map_err(failure)?;
        serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply))
    }

    pub(super) async fn predict(
        &self,
        url: &str,
        body: &Value,
        credential: Arc<EngineCredential>,
        cancel: &CancelSlot,
        vendor_id: &mut Option<String>,
    ) -> Result<String, EngineFailure> {
        let mut reply = self
            .reply(Method::POST, url, Some(body), &credential)
            .await?;
        *vendor_id = reply["id"]
            .as_str()
            .filter(|id| {
                !id.is_empty()
                    && id.len() <= 256
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
                    && (credential.expose().is_empty()
                        || !id
                            .as_bytes()
                            .windows(credential.expose().len())
                            .any(|window| window == credential.expose()))
            })
            .map(str::to_owned);
        if let Some(url) = reply.pointer("/urls/cancel").and_then(Value::as_str) {
            let url = url.to_owned();
            let adapter = self.clone();
            let cancel_credential = credential.clone();
            cancel.register(async move { adapter.cancel(&url, &cancel_credential).await });
        }
        let poll_url = reply
            .pointer("/urls/get")
            .and_then(Value::as_str)
            .map(str::to_owned);
        loop {
            match reply["status"].as_str() {
                Some("starting" | "processing") => {
                    let poll_url = poll_url
                        .as_deref()
                        .ok_or_else(|| failure(Outcome::MalformedReply))?;
                    tokio::time::sleep(self.poll_interval).await;
                    reply = self.reply(Method::GET, poll_url, None, &credential).await?;
                }
                Some("succeeded") => {
                    return reply["output"]
                        .as_str()
                        .map(str::to_owned)
                        .ok_or_else(|| failure(Outcome::MalformedReply))
                }
                Some("failed") => {
                    // The vendor's error text stays out of the log; the status is enough to
                    // tell a failed generation from a refused request.
                    tracing::warn!("Replicate prediction failed");
                    return Err(failure(Outcome::Refused));
                }
                Some(status @ ("canceled" | "aborted")) => {
                    let (code, message) = if status == "canceled" {
                        ("vendor_cancelled", "Replicate cancelled the prediction")
                    } else {
                        ("vendor_aborted", "Replicate aborted the prediction")
                    };
                    return Err(EngineFailure::Passthrough(Failure::new(
                        code.into(),
                        RefusalClass::Permanent,
                        message.into(),
                    )));
                }
                _ => return Err(failure(Outcome::MalformedReply)),
            }
        }
    }

    async fn cancel(&self, url: &str, credential: &EngineCredential) -> Result<(), CancelError> {
        let response = self.send(Method::POST, url, None, credential).await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(CancelError::Status(response.status().as_u16()))
        }
    }

    pub(super) async fn download(&self, raw: &str) -> Result<Vec<u8>, EngineFailure> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url.host_str().is_some_and(|host| {
            host == DELIVERY_HOST
                || host
                    .strip_suffix(DELIVERY_HOST)
                    .is_some_and(|prefix| prefix.ends_with('.'))
        }) {
            return Err(failure(Outcome::MalformedReply));
        }
        // The API credential is never sent to an output host.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if !response.status().is_success() {
            tracing::warn!(
                status = response.status().as_u16(),
                "Replicate output download refused"
            );
            return Err(failure(Outcome::Refused));
        }
        bounded_bytes(response, MAX_VIDEO_BYTES)
            .await
            .map_err(failure)
    }
}

pub(super) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}
