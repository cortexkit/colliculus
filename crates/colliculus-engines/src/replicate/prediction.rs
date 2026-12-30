use super::Replicate;
use crate::engine::{
    common::{self, Outcome},
    http::{self, bounded_bytes, https_url, ERROR_BYTES, TEXT_BYTES, VIDEO_BYTES},
    polled::{self, Miss, Reference},
    CancelError, CancelSlot, EngineCredential, EngineFailure, VendorJob,
};
use cortexkit_role_media::errors::{Failure, RefusalClass};
use reqwest::{Method, Response};
use serde_json::Value;
use std::sync::Arc;

const FAILURE: &str = "Replicate did not return usable video";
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
    ) -> Result<Value, Miss> {
        let response =
            self.send(method, url, body, credential)
                .await
                .map_err(|error| match error {
                    CancelError::Refused => Miss::from(EngineFailure::Passthrough(Failure::new(
                        "credential_scope_mismatch".into(),
                        RefusalClass::Permanent,
                        "credential scope does not permit this Replicate request".into(),
                    ))),
                    _ => Miss::lost(failure(Outcome::Unavailable)),
                })?;
        let status = response.status();
        if !status.is_success() {
            // Status only: Replicate's error bodies can echo request text.
            tracing::warn!(status = status.as_u16(), "Replicate refused the request");
            let headers = response.headers().clone();
            let outcome = match status.as_u16() {
                401 => {
                    // The vault can require structured evidence besides the status.
                    // Never retain the vendor's error text in the report.
                    let body = bounded_bytes(response, ERROR_BYTES)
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
            let code = common::unauthorized(status.as_u16(), &outcome);
            let failure = common::failure(outcome, code, http::retry_after_ms(&headers), FAILURE);
            return Err(Miss::from_status(status, &headers, failure));
        }
        let bytes = bounded_bytes(response, TEXT_BYTES)
            .await
            .map_err(|outcome| Miss::from_body(outcome, failure))?;
        serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply).into())
    }

    /// The job, and the reply that names it, which also has its first state.
    async fn start(
        &self,
        url: &str,
        body: &Value,
        credential: &EngineCredential,
    ) -> Result<(Reference, Value), EngineFailure> {
        let reply = self
            .reply(Method::POST, url, Some(body), credential)
            .await?;
        let id = reply["id"]
            .as_str()
            .and_then(|id| common::safe_id(id, credential.expose()))
            .map(str::to_owned);
        let address = |name: &str| reply["urls"][name].as_str().map(str::to_owned);
        let job = Reference {
            id,
            // Only a prediction that is over already needs no address to ask at.
            ask: address("get").unwrap_or_default(),
            result: None,
            cancel: address("cancel"),
        };
        Ok((job, reply))
    }

    /// Runs one prediction, or goes on with the one that `vendor_job` has saved, and
    /// returns the address of its video.
    pub(super) async fn predict(
        &self,
        url: &str,
        body: &Value,
        credential: Arc<EngineCredential>,
        vendor_job: Option<&VendorJob>,
        cancel: &CancelSlot,
        vendor_id: &mut Option<String>,
    ) -> Result<String, EngineFailure> {
        let (job, first) = match Reference::load(vendor_job, &credential)? {
            Some(job) => (job, None),
            None => {
                let (job, reply) = self.start(url, body, &credential).await?;
                (job, Some(reply))
            }
        };
        vendor_id.clone_from(&job.id);
        if let Some(url) = job.cancel.clone() {
            let adapter = self.clone();
            let credential = credential.clone();
            cancel.register(async move { adapter.cancel(&url, &credential).await });
        }
        let has_address = !job.ask.is_empty();
        if has_address {
            job.save(vendor_job, credential.expose());
        }
        polled::until_over(
            self.poll_interval,
            polled::QUESTION,
            Some(cancel),
            first,
            || self.reply(Method::GET, &job.ask, None, &credential),
            |reply: Value| match reply["status"].as_str() {
                Some("starting" | "processing") if has_address => Ok(None),
                Some("succeeded") => {
                    let output = reply["output"].as_str();
                    let output =
                        output.ok_or_else(|| Miss::over(failure(Outcome::MalformedReply)))?;
                    Ok(Some(output.to_owned()))
                }
                Some("failed") => {
                    // The vendor's error text stays out of the log; the status is enough to
                    // tell a failed generation from a refused request.
                    tracing::warn!("Replicate prediction failed");
                    Err(Miss::over(failure(Outcome::Refused)))
                }
                Some(status @ ("canceled" | "aborted")) => {
                    let (code, message) = if status == "canceled" {
                        ("vendor_cancelled", "Replicate cancelled the prediction")
                    } else {
                        ("vendor_aborted", "Replicate aborted the prediction")
                    };
                    Err(Miss::over(EngineFailure::Passthrough(Failure::new(
                        code.into(),
                        RefusalClass::Permanent,
                        message.into(),
                    ))))
                }
                _ => Err(failure(Outcome::MalformedReply).into()),
            },
        )
        .await
    }

    async fn cancel(&self, url: &str, credential: &EngineCredential) -> Result<(), CancelError> {
        let response = self.send(Method::POST, url, None, credential).await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(CancelError::Status(response.status().as_u16()))
        }
    }

    pub(super) async fn download(&self, raw: &str) -> Result<Vec<u8>, Miss> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url.host_str().is_some_and(|host| {
            host == DELIVERY_HOST
                || host
                    .strip_suffix(DELIVERY_HOST)
                    .is_some_and(|prefix| prefix.ends_with('.'))
        }) {
            return Err(failure(Outcome::MalformedReply).into());
        }
        // The API credential is never sent to an output host.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| Miss::lost(failure(Outcome::Unavailable)))?;
        if !response.status().is_success() {
            tracing::warn!(
                status = response.status().as_u16(),
                "Replicate output download refused"
            );
            return Err(Miss::from_status(
                response.status(),
                response.headers(),
                failure(Outcome::Refused),
            ));
        }
        bounded_bytes(response, VIDEO_BYTES)
            .await
            .map_err(|outcome| Miss::from_body(outcome, failure))
    }
}

pub(super) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}
