use super::Fal;
use crate::{
    engine::{CancelError, CancelSlot, EngineCredential, EngineFailure},
    openai::common::{self, Outcome},
};
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    usage::decimal_is_valid,
};
use reqwest::{header::HeaderMap, Method, Response, StatusCode, Url};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

const FAILURE: &str = "fal did not return a usable reply";
const MAX_REPLY_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
struct Ticket {
    request_id: String,
    status_url: String,
    response_url: String,
    cancel_url: String,
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

impl Fal {
    async fn queue_send(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Response, CancelError> {
        let url = https_url(url).ok_or(CancelError::Refused)?;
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
        builder.send().await.map_err(|_| CancelError::Unavailable)
    }

    async fn queue_reply(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Reply, EngineFailure> {
        let response = self
            .queue_send(method, url, body, credential)
            .await
            .map_err(|error| match error {
                CancelError::Refused => EngineFailure::Passthrough(Failure::new(
                    "credential_scope_mismatch".into(),
                    RefusalClass::Permanent,
                    "credential scope does not permit this fal request".into(),
                )),
                _ => failure(Outcome::Unavailable),
            })?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = match bounded_bytes(response, MAX_REPLY_BYTES).await {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            Err(error) if status.is_success() => return Err(error),
            Err(_) => Value::Null,
        };
        Ok(Reply {
            status,
            headers,
            body,
        })
    }

    pub(super) async fn queue(
        &self,
        url: &str,
        body: &Value,
        credential: Arc<EngineCredential>,
        cancel: &CancelSlot,
        vendor_id: &mut Option<String>,
    ) -> Result<Value, EngineFailure> {
        let reply = self
            .queue_reply(Method::POST, url, Some(body), &credential)
            .await?;
        if reply.status != StatusCode::OK {
            return Err(reply.failure(&credential, false));
        }
        let ticket: Ticket =
            serde_json::from_value(reply.body).map_err(|_| failure(Outcome::MalformedReply))?;
        let id = safe_text(&credential, &ticket.request_id);
        if !id.is_empty()
            && id.len() <= 256
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            *vendor_id = Some(id);
        }
        let adapter = self.clone();
        let cancel_credential = credential.clone();
        cancel
            .register(async move { adapter.cancel(&ticket.cancel_url, &cancel_credential).await });

        loop {
            let reply = self
                .queue_reply(Method::GET, &ticket.status_url, None, &credential)
                .await?;
            match (reply.status.as_u16(), reply.body["status"].as_str()) {
                (202, Some("IN_QUEUE" | "IN_PROGRESS")) => {
                    tokio::time::sleep(self.poll_interval).await
                }
                // fal uses COMPLETED for failure and cancellation too. Only the
                // result endpoint carries the model's actual HTTP outcome.
                (200, Some("COMPLETED")) => break,
                (200..=299, _) => return Err(failure(Outcome::MalformedReply)),
                _ => return Err(reply.failure(&credential, false)),
            }
        }
        let reply = self
            .queue_reply(Method::GET, &ticket.response_url, None, &credential)
            .await?;
        if let Some(units) = reply
            .headers
            .get("x-fal-billable-units")
            .and_then(|v| v.to_str().ok())
            .filter(|v| v.len() <= 32 && decimal_is_valid(v) && safe_text(&credential, v) == *v)
        {
            tracing::info!(
                vendor_request_id = vendor_id.as_deref(),
                billable_units = units,
                "fal reported billable units"
            );
        }
        if reply.status != StatusCode::OK {
            return Err(reply.failure(&credential, true));
        }
        Ok(reply.body)
    }

    async fn cancel(&self, url: &str, credential: &EngineCredential) -> Result<(), CancelError> {
        let response = self.queue_send(Method::PUT, url, None, credential).await?;
        match response.status().as_u16() {
            200 | 202 => Ok(()),
            400 => {
                let body = bounded_bytes(response, MAX_REPLY_BYTES)
                    .await
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
                if body
                    .as_ref()
                    .is_some_and(|body| body["status"] == "ALREADY_COMPLETED")
                {
                    Ok(())
                } else {
                    Err(CancelError::Status(400))
                }
            }
            status => Err(CancelError::Status(status)),
        }
    }
}

impl Reply {
    fn failure(&self, credential: &EngineCredential, model_result: bool) -> EngineFailure {
        let status = self.status.as_u16();
        let detail = model_result
            .then(|| self.body["detail"].as_str())
            .flatten()
            .map(|detail| safe_text(credential, detail));
        let message = detail
            .as_deref()
            .filter(|text| !text.is_empty())
            .unwrap_or(FAILURE);
        let outcome = match status {
            401 if credential.invalid_key.matches(status, &self.body, false) => {
                Outcome::CredentialInvalid
            }
            429 => Outcome::RateLimited,
            499 if model_result => {
                return EngineFailure::Passthrough(Failure::new(
                    "vendor_cancelled".into(),
                    RefusalClass::Permanent,
                    detail.unwrap_or_else(|| "fal cancelled the request".into()),
                ))
            }
            400..=499 => Outcome::Refused,
            200..=299 => Outcome::MalformedReply,
            _ => Outcome::Unavailable,
        };
        let hint = self
            .headers
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(common::seconds_to_ms);
        common::failure(outcome, None, hint, message)
    }
}

fn safe_text(credential: &EngineCredential, text: &str) -> String {
    // Error details are useful to the caller, but a vendor can echo the key.
    let key = String::from_utf8_lossy(credential.expose());
    if key.is_empty() {
        text.to_owned()
    } else {
        text.replace(key.as_ref(), "[redacted]")
    }
}

pub(super) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}

pub(super) fn https_url(raw: &str) -> Option<Url> {
    let url = Url::parse(raw).ok()?;
    (url.scheme() == "https" && url.username().is_empty() && url.password().is_none())
        .then_some(url)
}

pub(super) async fn bounded_bytes(
    mut response: Response,
    cap: usize,
) -> Result<Vec<u8>, EngineFailure> {
    if response
        .content_length()
        .is_some_and(|len| len > cap as u64)
    {
        return Err(failure(Outcome::MalformedReply));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure(Outcome::Unavailable))?
    {
        if chunk.len() > cap - bytes.len() {
            return Err(failure(Outcome::MalformedReply));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
