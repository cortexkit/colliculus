//! Gemini generateContent protocols for transcription and generated media.

use crate::engine::{
    common,
    http::{self, Base64},
    Engine, EngineReport, EngineRequest,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::store::Migration;
use cortexkit_role_media::errors::Refusal;
use reqwest::Client;
use serde::Serialize;
use serde_json::{json, Value};
use std::time::Duration;

mod error;
mod media;
pub(crate) use error::{classify_error, error_failure, retry_delay_ms};

#[cfg(test)]
mod media_tests;
#[cfg(test)]
mod tests;

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TranscribeBody<'a> {
    contents: [TranscribeContent<'a>; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_config: Option<Value>,
}

#[derive(Serialize)]
struct TranscribeContent<'a> {
    role: &'static str,
    parts: (Value, AudioPart<'a>),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AudioPart<'a> {
    inline_data: InlineData<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InlineData<'a> {
    mime_type: &'a str,
    data: Base64<'a>,
}

pub struct Gemini {
    thinking_level: Option<String>,
    opaque_image_background: bool,
    client: Client,
    timeout: Duration,
}

impl Gemini {
    pub fn new() -> Self {
        Self {
            thinking_level: Some("low".into()),
            opaque_image_background: false,
            client: http::client(),
            timeout: Duration::from_secs(300),
        }
    }

    pub fn with_thinking_level(mut self, level: Option<String>) -> Self {
        self.thinking_level = level;
        self
    }

    pub(crate) fn with_opaque_image_background(mut self, opaque: bool) -> Self {
        self.opaque_image_background = opaque;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn body<'a>(&self, request: &'a EngineRequest) -> Result<TranscribeBody<'a>, Refusal> {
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
        // model accepts. Gemini 4 Hydrogen supports low, medium, high and xhigh:
        // https://ai.google.dev/gemini-api/docs/models/gemini-4-hydrogen
        // `minimal` is unsupported on Gemini 4, so keep thinkingLevel at low:
        // https://ai.google.dev/gemini-api/docs/thinking
        // Field names follow the generateContent REST reference (inlineData, mimeType).
        Ok(TranscribeBody {
            contents: [TranscribeContent {
                role: "user",
                parts: (
                    json!({"text": instruction}),
                    AudioPart {
                        inline_data: InlineData {
                            mime_type: &input.audio.mime,
                            data: Base64(&request.media),
                        },
                    },
                ),
            }],
            generation_config: self
                .thinking_level
                .as_ref()
                .map(|level| json!({"thinkingConfig": {"thinkingLevel": level}})),
        })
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
        if !matches!(
            request.request.input,
            cortexkit_role_media::jobs::JobInput::Transcribe(_)
        ) {
            return self.run_media(request).await;
        }
        let body = self.body(&request)?;
        let mut builder = http::json_with_media(
            self.client.post(&request.url).timeout(self.timeout),
            &body,
            &request.media,
        );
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
            return Ok(classify_error(
                &request,
                &reply,
                common::TRANSCRIPTION_FAILURE,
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
            common::transcribe_report(text, measurements, id, request.decoded_duration_ms);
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

pub(crate) fn sum<'a>(values: impl IntoIterator<Item = &'a Value>) -> Option<String> {
    let mut total = None::<u64>;
    for value in values {
        if let Some(value) = common::quantity(value).and_then(|value| value.parse::<u64>().ok()) {
            total = Some(total.unwrap_or(0).checked_add(value)?);
        }
    }
    total.map(|value| value.to_string())
}
