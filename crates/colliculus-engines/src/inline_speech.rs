//! HTTP synthesis routes that return audio in the POST response.

use crate::{
    engine::{EngineCredential, EngineFailure},
    openai::common::{self, Outcome},
};
use cortexkit_role_media::errors::{Failure, Refusal, RefusalClass, RefusalDetail};
use reqwest::{
    header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER},
    Client, Response, StatusCode, Url,
};
use serde_json::{json, Value};
use std::time::Duration;

const FAILURE: &str = "speech provider did not return usable audio";
pub(crate) const WAV: &str = "audio/wav";
const MAX_AUDIO_BYTES: usize = 32 * 1024 * 1024;
const MAX_ERROR_BYTES: usize = 64 * 1024;

pub(crate) struct InlineSpeech {
    client: Client,
    pub(crate) timeout: Duration,
    #[cfg(test)]
    pub(crate) mock_origin: Option<Url>,
}

impl Default for InlineSpeech {
    fn default() -> Self {
        Self {
            client: common::client(),
            timeout: Duration::from_secs(300),
            #[cfg(test)]
            mock_origin: None,
        }
    }
}

impl InlineSpeech {
    pub(crate) async fn post_wav(
        &self,
        raw_url: &str,
        credential: Option<&EngineCredential>,
        body: &Value,
        allow_octet_stream: bool,
        billing_status: Option<StatusCode>,
    ) -> Result<Vec<u8>, EngineFailure> {
        let credential = credential.ok_or_else(scope_mismatch)?;
        let url = Url::parse(raw_url).map_err(|_| scope_mismatch())?;
        if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
            return Err(scope_mismatch());
        }
        if !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        {
            return Err(scope_mismatch());
        }
        let auth = common::auth_header(credential).map_err(|_| scope_mismatch())?;
        // Check the vendor URL before substituting the loopback address in tests.
        #[cfg(test)]
        let url = self.mock_origin.as_ref().map_or_else(
            || url.clone(),
            |origin| {
                let mut local = origin.clone();
                local.set_path(url.path());
                local.set_query(url.query());
                local
            },
        );
        let response = self
            .client
            .post(url)
            .timeout(self.timeout)
            .header(&credential.auth.header, auth)
            .header(ACCEPT, WAV)
            .json(body)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if response.status() != StatusCode::OK {
            return Err(classify(response, credential, billing_status).await);
        }
        // The reply itself must contain the negotiated audio. Never fetch a URL
        // from the response body or follow a redirect to get audio.
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| {
                let mime = value.trim();
                mime.eq_ignore_ascii_case(WAV)
                    || (allow_octet_stream && mime.eq_ignore_ascii_case("application/octet-stream"))
            })
        {
            return Err(failure(Outcome::MalformedReply));
        }
        let bytes = bounded_bytes(response, MAX_AUDIO_BYTES).await?;
        if bytes.is_empty() {
            return Err(failure(Outcome::EmptyResult));
        }
        if !bytes.starts_with(b"RIFF") || bytes.get(8..12) != Some(b"WAVE") {
            return Err(failure(Outcome::MalformedReply));
        }
        Ok(bytes)
    }
}

pub(crate) fn check_text_and_voice(text: &str, voice: &str, cap: usize) -> Result<usize, Refusal> {
    if text.trim().is_empty() {
        return Err(invalid("input.text"));
    }
    if voice.trim().is_empty() {
        return Err(invalid("input.voice"));
    }
    let characters = text.chars().count();
    if characters > cap {
        return Err(Refusal::new(
            "input_too_large".into(),
            "speech input exceeds the provider's character limit".into(),
            field("input.text"),
        ));
    }
    Ok(characters)
}

pub(crate) fn invalid(name: &str) -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "unsupported speech input".into(),
        field(name),
    )
}

fn field(name: &str) -> RefusalDetail {
    RefusalDetail::new(RefusalClass::Permanent).with_members([("field".into(), json!(name))].into())
}

fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this speech request".into(),
    ))
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, FAILURE)
}

async fn classify(
    response: Response,
    credential: &EngineCredential,
    billing_status: Option<StatusCode>,
) -> EngineFailure {
    let status = response.status();
    let retry_after_ms = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(common::seconds_to_ms);
    // Error bodies may echo submitted text. Use them only to match the
    // credential's invalid-key rule; no vendor text leaves the adapter.
    let outcome = match status.as_u16() {
        _ if Some(status) == billing_status => Outcome::Billing,
        429 => Outcome::RateLimited,
        408 => Outcome::Unavailable,
        status @ 400..=499 => {
            let body = bounded_bytes(response, MAX_ERROR_BYTES)
                .await
                .ok()
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .unwrap_or(Value::Null);
            if credential.invalid_key.matches(status, &body, false) {
                Outcome::CredentialInvalid
            } else {
                Outcome::Refused
            }
        }
        200..=299 => Outcome::MalformedReply,
        _ => Outcome::Unavailable,
    };
    common::failure(outcome, None, retry_after_ms, FAILURE)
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

#[cfg(test)]
mod tests;
