//! Gemini generateContent transcription protocol.

use crate::{
    engine::{Engine, EngineReport, EngineRequest},
    openai::common,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::store::Migration;
use cortexkit_role_media::errors::Refusal;
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

#[cfg(test)]
mod tests;

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub struct Gemini {
    thinking_level: Option<String>,
    client: Client,
    timeout: Duration,
}

impl Gemini {
    pub fn new() -> Self {
        Self {
            thinking_level: Some("low".into()),
            client: common::client(),
            timeout: Duration::from_secs(300),
        }
    }

    pub fn with_thinking_level(mut self, level: Option<String>) -> Self {
        self.thinking_level = level;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn body(&self, request: &EngineRequest) -> Result<Value, Refusal> {
        let input = common::input(request)?;
        let mut instruction =
            "Transcribe the audio. Return only the transcript, without commentary.".to_owned();
        if let Some(language) = common::language(input) {
            instruction.push_str(&format!("\nLanguage: {language}."));
        }
        if let Some(sentence) = common::bias_sentence(request) {
            instruction.push('\n');
            instruction.push_str(&sentence);
        }
        // Transcription needs no reasoning, so thinking runs at the lowest level the
        // model accepts. gemini-3.8-flash accepts low, medium and high only; its
        // model page says `minimal` "is not supported and returns an error".
        // Field names follow
        // the generateContent REST reference (inlineData, mimeType).
        let mut body = json!({
            "contents": [{"role":"user", "parts": [
                {"text":instruction},
                {"inlineData":{"mimeType":input.audio.mime,"data":STANDARD.encode(&request.media)}}
            ]}],
        });
        if let Some(level) = &self.thinking_level {
            body["generationConfig"] = json!({"thinkingConfig":{"thinkingLevel":level}});
        }
        Ok(body)
    }
}

impl Default for Gemini {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Engine for Gemini {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let body = self.body(&request)?;
        let mut builder = self
            .client
            .post(&request.url)
            .timeout(self.timeout)
            .json(&body);
        if let Some(credential) = &request.credential {
            builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
        }
        let reply = match common::receive(builder, request.decoded_duration_ms).await {
            Ok(reply) => reply,
            Err(report) => return Ok(*report),
        };
        if !reply.status.is_success() {
            let details = reply.body["error"]["details"].as_array();
            let reason = details
                .and_then(|details| {
                    details.iter().find(|detail| {
                        detail["@type"] == "type.googleapis.com/google.rpc.ErrorInfo"
                    })
                })
                .and_then(|detail| detail.get("reason"));
            let code = match reason {
                Some(reason) => common::provider_code(Some(reason)),
                None => common::provider_code(reply.body.pointer("/error/status")),
            };
            let status = reply.status.as_u16();
            let outcome = match status {
                _ if request.invalid_key_matches(
                    status,
                    &reply.body,
                    status == 400 && code.as_deref() == Some("API_KEY_INVALID"),
                ) =>
                {
                    common::Outcome::CredentialInvalid
                }
                429 => common::Outcome::RateLimited,
                400..=499 => common::Outcome::Refused,
                _ => common::Outcome::Unavailable,
            };
            let hint = details
                .and_then(|details| {
                    details.iter().find(|detail| {
                        detail["@type"] == "type.googleapis.com/google.rpc.RetryInfo"
                    })
                })
                .and_then(|detail| detail["retryDelay"].as_str())
                .and_then(|delay| delay.strip_suffix('s'))
                .and_then(common::seconds_to_ms);
            return Ok(common::error_report(
                outcome,
                code,
                hint,
                reply.request_id,
                request.decoded_duration_ms,
            ));
        }
        let usage = &reply.body["usageMetadata"];
        let mut measurements = Vec::new();
        for (modality, role) in [
            ("AUDIO", common::Role::InputAudio),
            ("TEXT", common::Role::Input),
        ] {
            if let Some(total) = sum(usage["promptTokensDetails"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|entry| entry["modality"] == modality)
                .map(|entry| &entry["tokenCount"]))
            {
                common::push_quantity(&mut measurements, total, role, common::Unit::Token);
            }
        }
        if let Some(total) = sum([&usage["candidatesTokenCount"], &usage["thoughtsTokenCount"]]) {
            common::push_quantity(
                &mut measurements,
                total,
                common::Role::Output,
                common::Unit::Token,
            );
        }
        let parts = reply
            .body
            .pointer("/candidates/0/content/parts")
            .and_then(Value::as_array);
        let text = parts.map(|parts| {
            parts
                .iter()
                .filter(|part| part["thought"] != true)
                .filter_map(|part| part["text"].as_str())
                .collect::<String>()
        });
        let id = reply
            .request_id
            .or_else(|| reply.body["responseId"].as_str().map(str::to_owned));
        let mut report =
            common::success_report(text, measurements, id, request.decoded_duration_ms);
        // A 200 reply can still carry no transcript: Gemini blocks the prompt
        // (promptFeedback.blockReason) or ends the candidate for a reason other
        // than a normal stop (finishReason, for example SAFETY or RECITATION).
        // Keep that reason as the provider code so a failed job says
        // why, and classify it: a block or abnormal finish is a refusal, while
        // a normal stop with no text is an empty result rather than a broken
        // reply. Usage measurements stay, because the input was still billed.
        if let Err(crate::engine::EngineFailure::Classified {
            outcome,
            provider_code,
            ..
        }) = &mut report.outcome
        {
            let blocked = common::provider_code(reply.body.pointer("/promptFeedback/blockReason"));
            let finish = common::provider_code(reply.body.pointer("/candidates/0/finishReason"));
            if let Some(code) = blocked {
                *outcome = common::Outcome::Refused;
                *provider_code = Some(code);
            } else if let Some(code) = finish {
                if !matches!(code.as_str(), "STOP" | "MAX_TOKENS") {
                    *outcome = common::Outcome::Refused;
                } else if *outcome == common::Outcome::MalformedReply {
                    *outcome = common::Outcome::EmptyResult;
                }
                // A normal stop says nothing about why the text is missing.
                if code != "STOP" {
                    *provider_code = Some(code);
                }
            }
        }
        Ok(report)
    }
}

fn sum<'a>(values: impl IntoIterator<Item = &'a Value>) -> Option<String> {
    let mut total = None::<u64>;
    for value in values {
        if let Some(value) = common::quantity(value).and_then(|value| value.parse::<u64>().ok()) {
            total = Some(total.unwrap_or(0).checked_add(value)?);
        }
    }
    total.map(|value| value.to_string())
}
