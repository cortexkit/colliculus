//! OpenAI transcription adapter. The base URL is an origin, without `/v1`.

use crate::engine::{Engine, EngineReport, EngineRequest};
use async_trait::async_trait;
use colliculus_core::store::Migration;
use cortexkit_role_media::errors::Refusal;
use reqwest::{multipart, Client};
use std::time::Duration;

pub(crate) mod common;
#[cfg(test)]
pub(crate) mod tests;

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub struct OpenAi {
    pub base_url: String,
    client: Client,
    timeout: Duration,
}

impl OpenAi {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            client: common::client(),
            timeout: Duration::from_secs(300),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for OpenAi {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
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
            .post(format!(
                "{}/v1/audio/transcriptions",
                self.base_url.trim_end_matches('/')
            ))
            .timeout(self.timeout)
            .multipart(form);
        if let Some(credential) = &request.credential {
            builder = builder.header(
                reqwest::header::AUTHORIZATION,
                common::auth_header(credential, true)?,
            );
        }
        let reply = match common::receive(builder, request.decoded_duration_ms).await {
            Ok(reply) => reply,
            Err(report) => return Ok(*report),
        };
        if !reply.status.is_success() {
            let code = common::provider_code(reply.body.pointer("/error/code"));
            let outcome = match reply.status.as_u16() {
                401 => common::Outcome::CredentialInvalid,
                429 if code.as_deref() == Some("insufficient_quota") => common::Outcome::Billing,
                429 => common::Outcome::RateLimited,
                400..=499 => common::Outcome::Refused,
                _ => common::Outcome::Unavailable,
            };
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
        Ok(common::success_report(
            reply.body["text"].as_str().map(str::to_owned),
            measurements,
            reply.request_id,
            request.decoded_duration_ms,
        ))
    }
}
