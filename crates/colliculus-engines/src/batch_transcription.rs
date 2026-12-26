//! Transport and reply helpers for direct, non-streaming transcription APIs.

use crate::engine::{
    common::{self, Outcome},
    http::{self, bounded_bytes, ERROR_BYTES, TEXT_BYTES},
    polled::Miss,
    CancelError, EngineCredential, EngineFailure, EngineReport,
};
use cortexkit_role_media::{
    bias::BiasApplied,
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, TranscribeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::{
    header::{HeaderMap, ACCEPT, CONTENT_TYPE},
    multipart, Client, Method, RequestBuilder, Response, StatusCode, Url,
};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone)]
pub(crate) struct Transport {
    client: Client,
    pub(crate) timeout: Duration,
    pub(crate) poll_interval: Duration,
    #[cfg(test)]
    pub(crate) mock_origin: Option<Url>,
}

impl Transport {
    pub(crate) fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(1),
            #[cfg(test)]
            mock_origin: None,
        }
    }

    async fn send(
        &self,
        method: Method,
        url: &Url,
        credential: &EngineCredential,
        prepare: impl FnOnce(RequestBuilder) -> RequestBuilder,
    ) -> Result<Response, CancelError> {
        if !is_https(url)
            || !url
                .host_str()
                .is_some_and(|host| credential.allows_host(host))
        {
            return Err(CancelError::Refused);
        }
        let auth = common::auth_header(credential).map_err(|_| CancelError::Refused)?;
        // Validate the production destination before rewriting it to the loopback fake.
        #[cfg(test)]
        let local = self.mock_origin.as_ref().map(|origin| {
            let mut local = origin.clone();
            local.set_path(url.path());
            local.set_query(url.query());
            local
        });
        #[cfg(test)]
        let url = local.as_ref().unwrap_or(url);
        let builder = self
            .client
            .request(method, url.clone())
            .timeout(self.timeout)
            .header(&credential.auth.header, auth);
        prepare(builder)
            .send()
            .await
            .map_err(|error| CancelError::Unavailable(crate::tls::fault(&error)))
    }

    pub(crate) async fn json_reply(
        &self,
        method: Method,
        url: &Url,
        credential: &EngineCredential,
        prepare: impl FnOnce(RequestBuilder) -> RequestBuilder,
        is_billing: impl FnOnce(u16, &Value) -> bool,
    ) -> Result<Value, Miss> {
        let response = self
            .send(method, url, credential, prepare)
            .await
            .map_err(send_miss)?;
        let status = response.status();
        if status.is_success() {
            return read_json(response, TEXT_BYTES).await;
        }
        let headers = response.headers().clone();
        // Match documented evidence without putting the vendor's error text in the report.
        let body = read_json(response, ERROR_BYTES)
            .await
            .unwrap_or(Value::Null);
        let outcome = if credential
            .invalid_key
            .matches(status.as_u16(), &body, false)
        {
            Outcome::CredentialInvalid
        } else if is_billing(status.as_u16(), &body) {
            Outcome::Billing
        } else {
            match status.as_u16() {
                429 => Outcome::RateLimited,
                400..=499 => Outcome::Refused,
                _ => Outcome::Unavailable,
            }
        };
        Err(status_miss(status, &headers, outcome))
    }

    pub(crate) async fn json(
        &self,
        method: Method,
        url: &Url,
        credential: &EngineCredential,
        form: Option<multipart::Form>,
        expected: StatusCode,
    ) -> Result<Value, Miss> {
        let response = self
            .send(method, url, credential, |builder| match form {
                Some(form) => builder.multipart(form),
                None => builder,
            })
            .await
            .map_err(send_miss)?;
        let response = check_status(response, expected, credential).await?;
        read_json(response, TEXT_BYTES).await
    }

    pub(crate) async fn transcript(
        &self,
        url: &Url,
        credential: &EngineCredential,
    ) -> Result<String, Miss> {
        // These APIs return the transcript on the authenticated jobs endpoint,
        // not at a separate media URL. The client never follows redirects.
        let response = self
            .send(Method::GET, url, credential, |builder| {
                builder.header(ACCEPT, "text/plain")
            })
            .await
            .map_err(send_miss)?;
        let response = check_status(response, StatusCode::OK, credential).await?;
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/plain"))
        {
            return Err(failure(Outcome::MalformedReply).into());
        }
        let bytes = bounded_bytes(response, TEXT_BYTES)
            .await
            .map_err(|outcome| Miss::from_body(outcome, failure))?;
        let text = String::from_utf8(bytes).map_err(|_| failure(Outcome::MalformedReply))?;
        if text.trim().is_empty() {
            return Err(failure(Outcome::EmptyResult).into());
        }
        Ok(text)
    }

    pub(crate) async fn cancel(
        &self,
        url: &Url,
        credential: &EngineCredential,
    ) -> Result<(), CancelError> {
        let response = self
            .send(Method::DELETE, url, credential, |builder| builder)
            .await?;
        match response.status() {
            StatusCode::OK => Ok(()),
            status => Err(CancelError::Status(status.as_u16())),
        }
    }
}

fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this transcription request".into(),
    ))
}

fn send_miss(error: CancelError) -> Miss {
    match error {
        CancelError::Refused => scope_mismatch().into(),
        _ => Miss::lost(failure(Outcome::Unavailable)),
    }
}

fn status_miss(status: StatusCode, headers: &HeaderMap, outcome: Outcome) -> Miss {
    let failure = common::failure(
        outcome,
        None,
        http::retry_after_ms(headers),
        common::TRANSCRIPTION_FAILURE,
    );
    Miss::from_status(status, headers, failure)
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, common::TRANSCRIPTION_FAILURE)
}

async fn check_status(
    response: Response,
    expected: StatusCode,
    credential: &EngineCredential,
) -> Result<Response, Miss> {
    let status = response.status();
    if status == expected {
        return Ok(response);
    }
    let headers = response.headers().clone();
    let outcome = match status.as_u16() {
        401 => {
            let body = read_json(response, ERROR_BYTES)
                .await
                .unwrap_or(Value::Null);
            if credential.invalid_key.matches(401, &body, false) {
                Outcome::CredentialInvalid
            } else {
                Outcome::Refused
            }
        }
        429 => Outcome::RateLimited,
        400..=499 => Outcome::Refused,
        200..=399 => Outcome::MalformedReply,
        _ => Outcome::Unavailable,
    };
    Err(status_miss(status, &headers, outcome))
}

async fn read_json(response: Response, cap: usize) -> Result<Value, Miss> {
    let bytes = bounded_bytes(response, cap)
        .await
        .map_err(|outcome| Miss::from_body(outcome, failure))?;
    serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply).into())
}

pub(crate) fn is_https(url: &Url) -> bool {
    url.scheme() == "https"
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
}

pub(crate) fn api_url(raw: &str) -> Result<Url, EngineFailure> {
    Url::parse(raw)
        .ok()
        .filter(is_https)
        .ok_or_else(scope_mismatch)
}

pub(crate) fn job_url(
    mut base: Url,
    id: &str,
    credential: &EngineCredential,
) -> Result<Url, EngineFailure> {
    // Both APIs return a job ID, not a URL. Never let a reply choose the host
    // or insert another path segment, or let a reflected key become a job ID.
    let id =
        common::safe_id(id, credential.expose()).ok_or_else(|| failure(Outcome::MalformedReply))?;
    base.set_query(None);
    base.path_segments_mut()
        .map_err(|_| failure(Outcome::MalformedReply))?
        .pop_if_empty()
        .push(id);
    Ok(base)
}

pub(crate) fn transcript_url(mut job: Url) -> Url {
    // Only called with an HTTPS job URL, which always has path segments.
    job.path_segments_mut()
        .expect("job URL has a path")
        .push("transcript");
    job
}

pub(crate) fn credential(value: Option<EngineCredential>) -> Result<EngineCredential, Refusal> {
    value.ok_or_else(|| {
        Refusal::new(
            "credential_scope_mismatch".into(),
            "batch transcription requires a scoped credential".into(),
            RefusalDetail::new(RefusalClass::Permanent),
        )
    })
}

pub(crate) fn audio_part(mime: &str, media: Vec<u8>) -> Result<multipart::Part, Refusal> {
    let extension = match mime {
        "audio/aac" => "aac",
        "audio/flac" => "flac",
        "audio/mp4" => "m4a",
        "video/mp4" => "mp4",
        "audio/mpeg" => "mp3",
        "audio/ogg" => "ogg",
        "audio/wav" => "wav",
        _ => return Err(common::invalid_input()),
    };
    multipart::Part::bytes(media)
        .file_name(format!("audio.{extension}"))
        .mime_str(mime)
        .map_err(|_| common::invalid_input())
}

pub(crate) fn report_text(
    result: Result<String, EngineFailure>,
    duration: u64,
    id: Option<String>,
    bias: BiasApplied,
) -> EngineReport {
    let result = result.map(|text| {
        JobOutput::Transcribe(TranscribeOutput::new(text, vec![], false).with_bias_applied(bias))
    });
    let measurements = result.is_ok().then(|| vec![duration_measurement(duration)]);
    EngineReport::new(result, measurements, id, duration)
}

pub(crate) fn report_json(
    text: Option<&str>,
    id: Option<String>,
    duration: u64,
    terms_sent: usize,
    terms_total: usize,
) -> EngineReport {
    let mut report = common::transcribe_report(
        text.map(str::to_owned),
        vec![duration_measurement(duration)],
        id,
        duration,
    );
    if terms_total != 0 {
        if let Ok(JobOutput::Transcribe(output)) = &mut report.outcome {
            output.bias_applied = Some(BiasApplied::new(
                terms_sent,
                terms_total - terms_sent,
                false,
            ));
        }
    }
    report
}

fn duration_measurement(duration: u64) -> Measurement {
    // Apply neither rounding nor a minimum; those belong to the catalog rate.
    let seconds = format!("{}.{:03}", duration / 1_000, duration % 1_000);
    Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        seconds.trim_end_matches('0').trim_end_matches('.').into(),
        Measure::Billed,
        Source::RequestDerived,
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod test_fixtures;
