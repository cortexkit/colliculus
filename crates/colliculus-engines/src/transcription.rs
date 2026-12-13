use crate::{
    engine::{EngineCredential, EngineFailure, EngineReport},
    openai::common::{self, Outcome, Role, Unit},
};
use cortexkit_role_media::{
    bias::BiasApplied,
    errors::{Failure, RefusalClass},
    jobs::JobOutput,
    usage::{Measure, Measurement, Source},
};
use reqwest::{Client, Method, RequestBuilder, Response, Url};
use serde_json::Value;
use std::time::Duration;

#[cfg(test)]
pub(crate) mod test_fixtures;

// Completed replies can contain word alignments for hours of audio, even when
// the adapter only consumes the transcript text.
const MAX_REPLY_BYTES: usize = 64 * 1024 * 1024;

pub(crate) struct Api {
    client: Client,
    pub timeout: Duration,
    #[cfg(test)]
    pub mock_origin: Option<Url>,
}

impl Api {
    pub fn new() -> Self {
        Self {
            client: common::client(),
            timeout: Duration::from_secs(300),
            #[cfg(test)]
            mock_origin: None,
        }
    }

    pub async fn send(
        &self,
        method: Method,
        url: Url,
        credential: &EngineCredential,
        build: impl FnOnce(RequestBuilder) -> RequestBuilder,
        is_billing: impl FnOnce(u16, &Value) -> bool,
    ) -> Result<Value, EngineFailure> {
        if !is_https(&url)
            || !url
                .host_str()
                .is_some_and(|host| credential.allows_host(host))
        {
            return Err(scope_mismatch());
        }
        let auth = common::auth_header(credential).map_err(|_| scope_mismatch())?;
        // Validate the production destination before rewriting it to the loopback fake.
        #[cfg(test)]
        let url = if let Some(origin) = &self.mock_origin {
            let mut local = origin.clone();
            local.set_path(url.path());
            local.set_query(url.query());
            local
        } else {
            url
        };
        let response = build(self.client.request(method, url).timeout(self.timeout))
            .header(&credential.auth.header, auth)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        let status = response.status();
        let retry = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(common::seconds_to_ms);
        let body = reply_body(response).await;
        if status.is_success() {
            return body;
        }
        // Match documented evidence without putting the vendor's error text in the report.
        let body = body.unwrap_or(Value::Null);
        let status = status.as_u16();
        let outcome = if credential.invalid_key.matches(status, &body, false) {
            Outcome::CredentialInvalid
        } else if is_billing(status, &body) {
            Outcome::Billing
        } else {
            match status {
                429 => Outcome::RateLimited,
                400..=499 => Outcome::Refused,
                _ => Outcome::Unavailable,
            }
        };
        Err(common::failure(
            outcome,
            None,
            retry,
            common::TRANSCRIPTION_FAILURE,
        ))
    }
}

async fn reply_body(mut response: Response) -> Result<Value, EngineFailure> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_REPLY_BYTES as u64)
    {
        return Err(failure(Outcome::MalformedReply));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| failure(Outcome::Unavailable))?
    {
        if chunk.len() > MAX_REPLY_BYTES - bytes.len() {
            return Err(failure(Outcome::MalformedReply));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply))
}

pub(crate) fn is_https(url: &Url) -> bool {
    url.scheme() == "https" && url.username().is_empty() && url.password().is_none()
}

pub(crate) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, common::TRANSCRIPTION_FAILURE)
}

pub(crate) fn scope_mismatch() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "credential_scope_mismatch".into(),
        RefusalClass::Permanent,
        "credential scope does not permit this transcription request".into(),
    ))
}

pub(crate) fn safe_id<'a>(id: &'a str, credential: &EngineCredential) -> Option<&'a str> {
    let key = String::from_utf8_lossy(credential.expose());
    (!id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && (key.is_empty() || !id.contains(key.as_ref())))
    .then_some(id)
}

pub(crate) fn report(
    text: Option<&str>,
    id: Option<String>,
    duration: u64,
    terms_sent: usize,
    terms_total: usize,
) -> EngineReport {
    // Deepgram and AssemblyAI price single-channel transcription on source
    // duration, but neither labels its reply duration as the billed quantity.
    let seconds = format!("{}.{:03}", duration / 1000, duration % 1000);
    let quantity = seconds.trim_end_matches('0').trim_end_matches('.').into();
    let mut report = common::transcribe_report(
        text.map(str::to_owned),
        vec![Measurement::new(
            Role::InputAudio,
            Unit::Second,
            quantity,
            Measure::Billed,
            Source::RequestDerived,
        )],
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

pub(crate) fn option_selector(report: &mut EngineReport, name: &str, enabled: bool) {
    report
        .selectors
        .insert(name.into(), if enabled { "on" } else { "off" }.into());
}
