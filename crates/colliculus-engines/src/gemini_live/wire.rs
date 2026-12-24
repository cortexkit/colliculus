use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat};
use cortexkit_role_media::errors::{Failure, RefusalClass};
use reqwest::{
    header::HeaderName, header::HeaderValue, Method, RequestBuilder, Response, StatusCode, Url,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::instrument::WithSubscriber;
use zeroize::Zeroizing;

use super::{
    CancelOutcome, CreateError, CreateRequest, GeminiLive, GeminiLiveEngine, InteractionRequest,
    MintedPass, PassLifetime, PhoneSecret, RevokeId, MODEL,
};
use crate::{
    engine::{
        http::bounded_bytes, realtime::ClientSecret, ClassifiedOutcome as Outcome,
        EngineCredential, EngineFailure,
    },
    openai::common,
    tls,
};

const MAX_REPLY_BYTES: usize = 256 * 1024;
const MAX_CONNECT_URL_BYTES: usize = 2_048;

#[derive(Deserialize)]
struct Created {
    id: String,
}

#[derive(Deserialize)]
struct MintReply {
    auth_token: ClientSecret,
    // Keep a well-formed pass revocable even if Google omits or corrupts the expiry member.
    #[serde(default)]
    expires_at: Value,
}

pub(super) fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, "Live Interactions exchange failed")
}

pub(super) fn status_failure(status: StatusCode) -> EngineFailure {
    let outcome = match status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Outcome::CredentialInvalid,
        StatusCode::TOO_MANY_REQUESTS => Outcome::RateLimited,
        _ if definite_refusal(status) => Outcome::Refused,
        _ => Outcome::Unavailable,
    };
    // Even an error code supplied by a peer could contain an echoed secret.
    common::failure(
        outcome,
        Some(format!("http_{}", status.as_u16())),
        None,
        "Live Interactions HTTP request failed",
    )
}

fn definite_refusal(status: StatusCode) -> bool {
    status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT
}

/// Logs why Google wasn't reached, if it's known: the caller of the module only
/// hears that the provider is unavailable.
fn not_sent(request: &'static str, error: &reqwest::Error) -> EngineFailure {
    let failure = tls::no_connection(error, failure(Outcome::Unavailable));
    if let Some(reason) = failure.fault() {
        tracing::warn!(
            request,
            reason,
            "Google wasn't reached for a Gemini Live request"
        );
    }
    failure
}

/// Logs which field Google objected to, since the status alone says nothing
/// about it. The message itself can quote the request, which holds the person's
/// context, so only names that look like API fields are kept from it.
async fn log_refusal(request: &'static str, response: Response) {
    let status = response.status().as_u16();
    let body = bounded_bytes(response, MAX_REPLY_BYTES)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_default();
    let (code, fields) = refusal_names(&body);
    tracing::warn!(
        request,
        status,
        code,
        fields,
        "Google refused a Gemini Live request"
    );
}

/// The error code and the quoted words of the message that look like API fields,
/// as in "Unknown parameter 'voice' at 'generation_config.speech_config'."
pub(super) fn refusal_names(body: &Value) -> (String, String) {
    fn names_a_field(word: &&str) -> bool {
        (1..=64).contains(&word.len())
            && word
                .bytes()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'[' | b']'))
    }
    let text = |key| body["error"][key].as_str().unwrap_or_default();
    let code = Some(text("code")).filter(names_a_field).unwrap_or_default();
    // Quoted words are every second piece between quote marks.
    let fields: Vec<_> = text("message")
        .split('\'')
        .skip(1)
        .step_by(2)
        .filter(names_a_field)
        .take(4)
        .collect();
    (code.to_owned(), fields.join(" "))
}

pub(super) fn auth(
    credential: &EngineCredential,
) -> Result<(HeaderName, HeaderValue), EngineFailure> {
    let name = HeaderName::from_bytes(credential.auth.header.as_bytes())
        .map_err(|_| failure(Outcome::Refused))?;
    let value = common::auth_header(credential).map_err(|_| failure(Outcome::Refused))?;
    Ok((name, value))
}

pub(super) fn endpoint(
    base: &str,
    credential: &EngineCredential,
    segments: &[&str],
) -> Result<Url, EngineFailure> {
    let mut url = Url::parse(base).map_err(|_| failure(Outcome::Refused))?;
    let loopback_test = cfg!(test) && url.scheme() == "http" && url.host_str() == Some("127.0.0.1");
    if !(url.scheme() == "https" || loopback_test)
        || !url
            .host_str()
            .is_some_and(|host| credential.allows_host(host))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(failure(Outcome::Refused));
    }
    url.path_segments_mut()
        .map_err(|_| failure(Outcome::Refused))?
        .pop_if_empty()
        .extend(segments);
    Ok(url)
}

pub(super) fn valid_interaction_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn exact_expiry(lifetime: PassLifetime) -> Result<u64, EngineFailure> {
    let expires_at_ms = lifetime.bound_ms.min(
        lifetime
            .issued_at_ms
            .saturating_add(lifetime.token_max_ttl_ms),
    );
    if lifetime.issued_at_ms >= expires_at_ms {
        return Err(EngineFailure::Passthrough(Failure::new(
            "admission_lapsed".into(),
            RefusalClass::Permanent,
            "The call's routing admission is no longer valid for minting.".into(),
        )));
    }
    Ok(expires_at_ms)
}

impl GeminiLive {
    fn request(
        &self,
        method: Method,
        url: Url,
        credential: &EngineCredential,
    ) -> Result<RequestBuilder, EngineFailure> {
        let (name, value) = auth(credential)?;
        Ok(self
            .client
            .request(method, url)
            .header(name, value)
            .timeout(self.timeout))
    }

    async fn read_json<T: serde::de::DeserializeOwned>(
        response: Response,
    ) -> Result<T, EngineFailure> {
        let bytes = Zeroizing::new(
            bounded_bytes(response, MAX_REPLY_BYTES)
                .await
                .map_err(failure)?,
        );
        serde_json::from_slice(&bytes).map_err(|_| failure(Outcome::MalformedReply))
    }
}

#[async_trait]
impl GeminiLiveEngine for GeminiLive {
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError> {
        let url = endpoint(request.base_url, request.credential, &["interactions"])
            .map_err(CreateError::Refused)?;
        let tools: Vec<_> = request
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                })
            })
            .collect();
        let response = self
            .request(Method::POST, url, request.credential)
            .map_err(CreateError::Refused)?
            .json(&json!({
                "model": MODEL,
                "store": false,
                "system_instruction": request.system_instruction,
                "tools": tools,
                "generation_config": {
                    // From "low" upwards Google adds background reasoning, which cost
                    // three times as much in the same scripted call (2026-12-24) and
                    // chose the tools no better.
                    "thinking_level": "minimal",
                    // A list with one entry per speaker; Google refuses a bare object.
                    "speech_config": [{"voice": request.voice}],
                },
                "input": request.silent_seed,
                "input_mode": "silent",
            }))
            .send()
            .await
            .map_err(|error| CreateError::Unknown(not_sent("create", &error)))?;
        let status = response.status();
        if definite_refusal(status) {
            log_refusal("create", response).await;
            return Err(CreateError::Refused(status_failure(status)));
        }
        if !status.is_success() {
            return Err(CreateError::Unknown(status_failure(status)));
        }
        let created: Created = Self::read_json(response)
            .await
            .map_err(CreateError::Unknown)?;
        if !valid_interaction_id(&created.id) {
            return Err(CreateError::Unknown(failure(Outcome::MalformedReply)));
        }
        Ok(created.id)
    }

    async fn mint(
        &self,
        request: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        let expires_at_ms = exact_expiry(lifetime)?;
        // A floor could expire the pass before it can connect. Keep the vendor's
        // rounded-up deadline separately so cleanup covers the fractional gap.
        let vendor_expires_at_s = expires_at_ms.div_ceil(1_000);
        let vendor_expires_at_ms = vendor_expires_at_s
            .checked_mul(1_000)
            .ok_or_else(|| failure(Outcome::Refused))?;
        let expire_time = DateTime::from_timestamp(vendor_expires_at_s as i64, 0)
            .ok_or_else(|| failure(Outcome::Refused))?;
        if !valid_interaction_id(request.interaction_id) {
            return Err(failure(Outcome::Refused));
        }
        let url = endpoint(
            request.base_url,
            request.credential,
            &["interactions", request.interaction_id, "auth_tokens"],
        )?;
        let mut connect_url = endpoint(
            request.base_url,
            request.credential,
            &[
                "interactions",
                &format!("{}:webrtc", request.interaction_id),
            ],
        )?;
        // The adapter's loopback wire tests still check the production HTTPS phone answer.
        connect_url
            .set_scheme("https")
            .map_err(|_| failure(Outcome::Refused))?;
        let response = self
            .request(Method::POST, url, request.credential)?
            .json(&json!({"expire_time": expire_time.to_rfc3339_opts(SecondsFormat::Secs, true)}))
            .send()
            .await
            .map_err(|error| not_sent("mint", &error))?;
        let status = response.status();
        if !status.is_success() {
            log_refusal("mint", response).await;
            return Err(status_failure(status));
        }
        let minted: MintReply = Self::read_json(response).await?;
        let pass = minted.auth_token.expose();
        let revoke_id = pass
            .strip_prefix("auth_tokens/")
            .and_then(RevokeId::from_suffix)
            .ok_or_else(|| failure(Outcome::MalformedReply))?;
        let reported = minted
            .expires_at
            .as_str()
            .and_then(|value| DateTime::parse_from_rfc3339(value).ok());
        connect_url
            .query_pairs_mut()
            .append_pair("auth_token", pass);
        let connect_url = PhoneSecret::new(connect_url.into());
        if reported.is_none_or(|value| value != expire_time)
            || connect_url.expose().len() > MAX_CONNECT_URL_BYTES
        {
            // A mismatched grant must not escape, even when its expiry was shorter.
            let _ = self.revoke(request, &revoke_id).await;
            return Err(failure(Outcome::MalformedReply));
        }
        Ok(MintedPass {
            pass: PhoneSecret(minted.auth_token),
            connect_url,
            revoke_id,
            expires_at_ms,
            vendor_expires_at_ms,
        })
    }

    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        revoke_id: &RevokeId,
    ) -> Result<(), EngineFailure> {
        if !valid_interaction_id(request.interaction_id) {
            return Err(failure(Outcome::Refused));
        }
        let url = endpoint(
            request.base_url,
            request.credential,
            &[
                "interactions",
                request.interaction_id,
                "auth_tokens",
                revoke_id.expose(),
            ],
        )?;
        let response = self
            .request(Method::DELETE, url, request.credential)?
            .send()
            // Transport diagnostics must not print the revoke suffix in the path.
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await
            .map_err(|error| tls::no_connection(&error, failure(Outcome::Unavailable)))?;
        match response.status() {
            status if status.is_success() => Ok(()),
            // Cleanup can resume after Google accepted a revoke but before it was recorded.
            StatusCode::NOT_FOUND | StatusCode::GONE => Ok(()),
            status => Err(status_failure(status)),
        }
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        self.cancel_socket(request).await
    }
}
