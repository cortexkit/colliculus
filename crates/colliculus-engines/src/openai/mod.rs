//! OpenAI transcription and image generation protocols.

use crate::engine::{common, http, Engine, EngineReport, EngineRequest};
use async_trait::async_trait;
use colliculus_core::store::Migration;
use cortexkit_role_media::errors::Refusal;
use reqwest::{multipart, Client};
use std::time::Duration;

mod images;
pub mod stream;

/// Maps an OpenAI error reply to an outcome. Shared by every OpenAI endpoint
/// colliculus calls, so a billing code learned on one is honoured on all.
pub(super) fn error_outcome(status: u16, code: Option<&str>, invalid_key: bool) -> common::Outcome {
    match status {
        _ if invalid_key => common::Outcome::CredentialInvalid,
        // Both codes mean the key's paid balance is spent, not a burst limit:
        // retrying cannot succeed. As billing, the attempt reports the key to
        // routing, which then stops choosing it for a while.
        // `credit_balance_exhausted` is what prepaid-credit keys return.
        429 if billing_code(code) => common::Outcome::Billing,
        429 => common::Outcome::RateLimited,
        400..=499 => common::Outcome::Refused,
        _ => common::Outcome::Unavailable,
    }
}

fn billing_code(code: Option<&str>) -> bool {
    matches!(
        code,
        Some("insufficient_quota" | "credit_balance_exhausted")
    )
}

/// WebSocket error events carry a code but no HTTP status. Ordinary event
/// errors may reject just one operation, not the credential or account.
pub fn realtime_error_outcome(code: Option<&str>) -> Option<common::Outcome> {
    if billing_code(code) {
        Some(common::Outcome::Billing)
    } else if code == Some("rate_limit_exceeded") {
        Some(common::Outcome::RateLimited)
    } else {
        None
    }
}

#[cfg(test)]
pub(crate) mod tests;

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub struct OpenAi {
    client: Client,
    timeout: Duration,
}

impl OpenAi {
    pub fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl Default for OpenAi {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Engine for OpenAi {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        if matches!(
            request.request.input,
            cortexkit_role_media::jobs::JobInput::Image(_)
        ) {
            return images::run(&self.client, self.timeout, request).await;
        }
        let input = common::input(&request)?;
        let extension = match input.audio.mime.as_str() {
            "audio/mp4" => "mp4",
            "audio/mpeg" => "mp3",
            "audio/flac" => "flac",
            _ => "wav",
        };
        let file = multipart::Part::bytes(request.media.clone())
            .file_name(format!("audio.{extension}"))
            .mime_str(&input.audio.mime)
            .map_err(|_| common::invalid_input())?;
        let mut form = multipart::Form::new()
            .text("model", request.request.model.clone())
            .text("response_format", "json")
            .part("file", file);
        if let Some(language) = common::language(input) {
            form = form.text("language", language);
        }
        if let Some(prompt) = common::bias_sentence(&request) {
            form = form.text("prompt", prompt);
        }
        let mut builder = self
            .client
            .post(&request.url)
            .timeout(self.timeout)
            .multipart(form);
        if let Some(credential) = &request.credential {
            builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
        }
        let reply = match http::receive(
            builder,
            http::TEXT_BYTES,
            request.decoded_duration_ms,
            common::TRANSCRIPTION_FAILURE,
        )
        .await
        {
            Ok(reply) => reply,
            Err(report) => return Ok(*report),
        };
        if !reply.status.is_success() {
            let code = common::provider_code(reply.body.pointer("/error/code"));
            let status = reply.status.as_u16();
            let outcome = error_outcome(
                status,
                code.as_deref(),
                request.invalid_key_matches(status, &reply.body, status == 401),
            );
            let hint = reply
                .headers
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(common::seconds_to_ms);
            return Ok(common::error_report(
                outcome,
                code,
                hint,
                reply.request_id,
                request.decoded_duration_ms,
                common::TRANSCRIPTION_FAILURE,
            ));
        }
        let usage = &reply.body["usage"];
        let mut measurements = Vec::new();
        match usage["type"].as_str() {
            Some("tokens") => {
                common::push_number(
                    &mut measurements,
                    &usage["input_token_details"]["audio_tokens"],
                    common::Role::InputAudio,
                    common::Unit::Token,
                );
                common::push_number(
                    &mut measurements,
                    &usage["input_token_details"]["text_tokens"],
                    common::Role::Input,
                    common::Unit::Token,
                );
                common::push_number(
                    &mut measurements,
                    &usage["output_tokens"],
                    common::Role::Output,
                    common::Unit::Token,
                );
            }
            Some("duration") => common::push_number(
                &mut measurements,
                &usage["seconds"],
                common::Role::InputAudio,
                common::Unit::Second,
            ),
            _ => {}
        }
        Ok(common::transcribe_report(
            reply.body["text"].as_str().map(str::to_owned),
            measurements,
            reply.request_id,
            request.decoded_duration_ms,
        ))
    }
}
