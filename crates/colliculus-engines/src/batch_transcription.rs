use crate::{
    engine::{CancelError, EngineCredential, EngineFailure, EngineReport},
    openai::common::{self, Outcome},
};
use cortexkit_role_media::{
    bias::BiasApplied,
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::{JobOutput, TranscribeOutput},
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use reqwest::{
    header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER},
    multipart, Client, Method, RequestBuilder, Response, StatusCode, Url,
};
use serde_json::Value;
use std::time::Duration;

const MAX_JSON_BYTES: usize = 1024 * 1024;
const MAX_TEXT_BYTES: usize = 8 * 1024 * 1024;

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
            client: common::client(),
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
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(CancelError::Refused);
        }
        let auth = common::auth_header(credential).map_err(|_| CancelError::Refused)?;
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
            .map_err(|_| CancelError::Unavailable)
    }

    pub(crate) async fn json(
        &self,
        method: Method,
        url: &Url,
        credential: &EngineCredential,
        form: Option<multipart::Form>,
        expected: StatusCode,
    ) -> Result<Value, EngineFailure> {
        let response = self
            .send(method, url, credential, |builder| match form {
                Some(form) => builder.multipart(form),
                None => builder,
            })
            .await
            .map_err(send_failure)?;
        let response = check_status(response, expected, credential).await?;
        serde_json::from_slice(&bounded_bytes(response, MAX_JSON_BYTES).await?)
            .map_err(|_| failure(Outcome::MalformedReply))
    }

    pub(crate) async fn transcript(
        &self,
        url: &Url,
        credential: &EngineCredential,
    ) -> Result<String, EngineFailure> {
        // These APIs return the transcript on the authenticated jobs endpoint,
        // not at a separate media URL. The client never follows redirects.
        let response = self
            .send(Method::GET, url, credential, |builder| {
                builder.header(ACCEPT, "text/plain")
            })
            .await
            .map_err(send_failure)?;
        let response = check_status(response, StatusCode::OK, credential).await?;
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/plain"))
        {
            return Err(failure(Outcome::MalformedReply));
        }
        let text = String::from_utf8(bounded_bytes(response, MAX_TEXT_BYTES).await?)
            .map_err(|_| failure(Outcome::MalformedReply))?;
        if text.trim().is_empty() {
            return Err(failure(Outcome::EmptyResult));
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

fn send_failure(error: CancelError) -> EngineFailure {
    match error {
        CancelError::Refused => EngineFailure::Passthrough(Failure::new(
            "credential_scope_mismatch".into(),
            RefusalClass::Permanent,
            "credential scope does not permit this transcription request".into(),
        )),
        _ => failure(Outcome::Unavailable),
    }
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, common::TRANSCRIPTION_FAILURE)
}

async fn check_status(
    response: Response,
    expected: StatusCode,
    credential: &EngineCredential,
) -> Result<Response, EngineFailure> {
    let status = response.status();
    if status == expected {
        return Ok(response);
    }
    let outcome = match status.as_u16() {
        401 => {
            let body = bounded_bytes(response, MAX_JSON_BYTES)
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
        429 => {
            let hint = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(common::seconds_to_ms);
            return Err(common::failure(
                Outcome::RateLimited,
                None,
                hint,
                common::TRANSCRIPTION_FAILURE,
            ));
        }
        400..=499 => Outcome::Refused,
        200..=399 => Outcome::MalformedReply,
        _ => Outcome::Unavailable,
    };
    Err(failure(outcome))
}

async fn bounded_bytes(mut response: Response, cap: usize) -> Result<Vec<u8>, EngineFailure> {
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

pub(crate) fn submit_url(raw: &str) -> Result<Url, EngineFailure> {
    Url::parse(raw)
        .ok()
        .filter(|url| {
            url.scheme() == "https"
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
        })
        .ok_or_else(|| send_failure(CancelError::Refused))
}

pub(crate) fn job_url(
    mut base: Url,
    id: &str,
    credential: &EngineCredential,
) -> Result<Url, EngineFailure> {
    // Both APIs return a job ID, not a URL. Never let a reply choose the host
    // or insert another path segment, or let a reflected key become a job ID.
    let key = credential.expose();
    if id.is_empty()
        || id.len() > 256
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        || (!key.is_empty() && id.as_bytes().windows(key.len()).any(|part| part == key))
    {
        return Err(failure(Outcome::MalformedReply));
    }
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
        "audio/amr" => "amr",
        "audio/flac" => "flac",
        "audio/mp4" => "m4a",
        "video/mp4" => "mp4",
        "audio/mpeg" => "mp3",
        "audio/ogg" => "ogg",
        "audio/wav" => "wav",
        "video/mpeg" => "mpeg",
        _ => return Err(common::invalid_input()),
    };
    multipart::Part::bytes(media)
        .file_name(format!("audio.{extension}"))
        .mime_str(mime)
        .map_err(|_| common::invalid_input())
}

pub(crate) fn report(
    result: Result<String, EngineFailure>,
    duration: u64,
    id: Option<String>,
    bias: BiasApplied,
) -> EngineReport {
    let result = result.map(|text| {
        JobOutput::Transcribe(TranscribeOutput::new(text, vec![], false).with_bias_applied(bias))
    });
    let measurements = result.is_ok().then(|| {
        // Both vendors price the submitted audio's duration. Apply neither
        // rounding nor a minimum here; those belong to the catalog rate.
        let seconds = format!("{}.{:03}", duration / 1_000, duration % 1_000);
        vec![Measurement::new(
            MeasurementRole::InputAudio,
            Unit::Second,
            seconds.trim_end_matches('0').trim_end_matches('.').into(),
            Measure::Billed,
            Source::RequestDerived,
        )]
    });
    EngineReport::new(result, measurements, id, duration)
}

#[cfg(test)]
mod tests;
