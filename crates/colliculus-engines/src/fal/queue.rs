use super::Fal;
use crate::engine::{
    common::{self, Outcome},
    http::{self, bounded_bytes, collect, https_url, Collected, ERROR_BYTES, TEXT_BYTES},
    polled::{self, Miss, Reference},
    CancelError, CancelSlot, EngineCredential, EngineFailure, VendorJob,
};
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    usage::decimal_is_valid,
};
use reqwest::{header::HeaderMap, Method, Response, StatusCode};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

const FAILURE: &str = "fal did not return a usable reply";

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
            .header(&credential.auth.header, auth)
            .header(
                "X-Fal-Object-Lifecycle-Preference",
                r#"{"expiration_duration_seconds": 604800}"#,
            );
        // Don't send X-Fal-Store-IO: 0. fal then forgets the result somewhere between
        // 30 minutes and two hours after the end, so a computer that slept
        // meanwhile would lose a video that was paid for.
        if let Some(body) = body {
            builder = builder.json(body);
        }
        builder
            .send()
            .await
            .map_err(|error| CancelError::Unavailable(crate::tls::fault(&error)))
    }

    async fn queue_reply(
        &self,
        method: Method,
        url: &str,
        body: Option<&Value>,
        credential: &EngineCredential,
    ) -> Result<Reply, Miss> {
        let response = self
            .queue_send(method, url, body, credential)
            .await
            .map_err(|error| match error {
                CancelError::Refused => Miss::from(EngineFailure::Passthrough(Failure::new(
                    "credential_scope_mismatch".into(),
                    RefusalClass::Permanent,
                    "credential scope does not permit this fal request".into(),
                ))),
                _ => Miss::lost(failure(Outcome::Unavailable)),
            })?;
        let Collected {
            status,
            headers,
            bytes,
        } = collect(response, TEXT_BYTES).await;
        let body = match bytes {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            Err(outcome) if status.is_success() => return Err(Miss::from_body(outcome, failure)),
            Err(_) => Value::Null,
        };
        Ok(Reply {
            status,
            headers,
            body,
        })
    }

    async fn start(
        &self,
        url: &str,
        body: &Value,
        credential: &EngineCredential,
    ) -> Result<Reference, EngineFailure> {
        let reply = self
            .queue_reply(Method::POST, url, Some(body), credential)
            .await?;
        if reply.status != StatusCode::OK {
            return Err(reply.failure(credential, false));
        }
        let ticket: Ticket =
            serde_json::from_value(reply.body).map_err(|_| failure(Outcome::MalformedReply))?;
        let id = common::safe_id(&ticket.request_id, credential.expose());
        Ok(Reference {
            id: id.map(str::to_owned),
            ask: ticket.status_url,
            result: Some(ticket.response_url),
            cancel: Some(ticket.cancel_url),
        })
    }

    /// How far the job is.
    async fn state(&self, url: &str, credential: &EngineCredential) -> Result<Reply, Miss> {
        let reply = self.queue_reply(Method::GET, url, None, credential).await?;
        if reply.status.is_success() {
            return Ok(reply);
        }
        if result_is_gone(reply.status) {
            return Err(gone().into());
        }
        let failure = reply.failure(credential, false);
        Err(Miss::from_status(reply.status, &reply.headers, failure))
    }

    /// The reply of the model, which can also be its failure. `has_failed` is what fal
    /// said about it before.
    async fn result(
        &self,
        url: &str,
        credential: &EngineCredential,
        has_failed: bool,
    ) -> Result<Reply, Miss> {
        let reply = self.queue_reply(Method::GET, url, None, credential).await?;
        // A failed job keeps its error status, also one that otherwise means that a
        // server is overloaded. The model's own errors come as a list:
        // https://docs.fal.ai/documentation/model-apis/errors
        if reply.status == StatusCode::OK || has_failed || reply.body["detail"].is_array() {
            return Ok(reply);
        }
        if result_is_gone(reply.status) {
            return Err(gone().into());
        }
        let failure = reply.failure(credential, true);
        Err(Miss::from_status(reply.status, &reply.headers, failure))
    }

    /// Runs one job in the queue, or goes on with the one that `vendor_job` has saved,
    /// and returns the model's reply.
    pub(super) async fn queue(
        &self,
        url: &str,
        body: &Value,
        credential: Arc<EngineCredential>,
        vendor_job: Option<&VendorJob>,
        cancel: &CancelSlot,
        vendor_id: &mut Option<String>,
    ) -> Result<Value, EngineFailure> {
        let job = match Reference::load(vendor_job, &credential)? {
            Some(job) => job,
            None => self.start(url, body, &credential).await?,
        };
        let result_url = job.result.as_deref().ok_or_else(polled::unreadable)?;
        vendor_id.clone_from(&job.id);
        if let Some(url) = job.cancel.clone() {
            let adapter = self.clone();
            let credential = credential.clone();
            cancel.register(async move { adapter.cancel(&url, &credential).await });
        }
        job.save(vendor_job, credential.expose());

        let has_failed = polled::until_over(
            self.poll_interval,
            polled::QUESTION,
            Some(cancel),
            None,
            || self.state(&job.ask, &credential),
            |reply: Reply| match (reply.status.as_u16(), reply.body["status"].as_str()) {
                (202, Some("IN_QUEUE" | "IN_PROGRESS")) => Ok(None),
                // fal uses COMPLETED for failure and cancellation too. Only the
                // result endpoint carries the model's actual HTTP outcome.
                (200, Some("COMPLETED")) => Ok(Some(
                    reply.body["error"].is_string() || reply.body["error_type"].is_string(),
                )),
                _ => Err(failure(Outcome::MalformedReply).into()),
            },
        )
        .await?;
        let reply = polled::answer(self.poll_interval, self.timeout, || {
            self.result(result_url, &credential, has_failed)
        })
        .await?;
        if let Some(units) = reply
            .headers
            .get("x-fal-billable-units")
            .and_then(|v| v.to_str().ok())
            .filter(|v| {
                v.len() <= 32 && decimal_is_valid(v) && !common::holds_key(v, credential.expose())
            })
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
                let body = bounded_bytes(response, ERROR_BYTES)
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
        // fal's error `detail` is never kept: a model can echo the submitted
        // text or prompt in it. The outcome class carries why it failed.
        let outcome = match status {
            401 if credential.invalid_key.matches(status, &self.body, false) => {
                Outcome::CredentialInvalid
            }
            429 => Outcome::RateLimited,
            499 if model_result => {
                return EngineFailure::Passthrough(Failure::new(
                    "vendor_cancelled".into(),
                    RefusalClass::Permanent,
                    "fal cancelled the request".into(),
                ))
            }
            // fal answers so when the account's credit is used up, for example "User is
            // locked. Reason: Exhausted balance." Its error pages don't list it.
            403 if self.body["detail"]
                .as_str()
                .is_some_and(|detail| detail.starts_with("User is locked")) =>
            {
                Outcome::Billing
            }
            400..=499 => Outcome::Refused,
            200..=299 => Outcome::MalformedReply,
            _ => Outcome::Unavailable,
        };
        let code = common::unauthorized(status, &outcome);
        common::failure(outcome, code, http::retry_after_ms(&self.headers), FAILURE)
    }
}

pub(super) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}

pub(super) fn result_is_gone(status: StatusCode) -> bool {
    matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE)
}

pub(super) fn gone() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "vendor_result_gone".into(),
        RefusalClass::Permanent,
        "The result is gone from fal. The provider may still have charged for it.".into(),
    ))
}
