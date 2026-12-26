use super::*;
use crate::engine::http::Base64;
use cortexkit_role_media::usage::{Measure, Source};
use serde::Serialize;

// The page also names raw A-law and mu-law only to say that they don't work:
// https://ai.google.dev/gemini-api/docs/transcribe#supported-formats
const FORMATS: &[&str] = &[
    "audio/wav",
    "audio/mp3",
    "audio/aiff",
    "audio/aac",
    "audio/ogg",
    "audio/flac",
    "audio/mpeg",
    "audio/m4a",
    "audio/l16",
    "audio/opus",
    "audio/webm",
];
// Inline requests have a 100 MB payload limit. Base64 expands 70 MiB of audio
// to about 97.9 MB, leaving room for JSON and the bounded vocabulary:
// https://ai.google.dev/gemini-api/docs/file-input-methods#inline-data
const MAX_INPUT_BYTES: usize = 70 * 1024 * 1024;
const MAX_DURATION_MS: u64 = 3_600_000;
// The model takes only these BCP-47 codes as language hints, and detects the
// language itself when none is given:
// https://ai.google.dev/gemini-api/docs/transcribe#supported-languages
// The engine row declares their primary subtags, so a caller's `en` is admitted
// as well as `en-US`; `hint` turns the caller's tag into one of these codes.
const LANGUAGE_CODES: &[&str] = &[
    "af-ZA",
    "am-ET",
    "ar-EG",
    "hy-AM",
    "as-IN",
    "az-AZ",
    "be-BY",
    "bn-BD",
    "bn-IN",
    "bs-BA",
    "bg-BG",
    "rup-BG",
    "my-MM",
    "yue-Hant-HK",
    "ca-ES",
    "ceb",
    "km-KH",
    "hr-HR",
    "cs-CZ",
    "da-DK",
    "nl-NL",
    "en-GB",
    "en-IN",
    "en-US",
    "et-EE",
    "fa-IR",
    "fil-PH",
    "fi-FI",
    "fr-FR",
    "gl-ES",
    "ka-GE",
    "de-DE",
    "el-GR",
    "gu-IN",
    "ha-NG",
    "he-IL",
    "hi-IN",
    "hu-HU",
    "is-IS",
    "id-ID",
    "it-IT",
    "ja-JP",
    "jv-ID",
    "kea-CV",
    "kn-IN",
    "kk-KZ",
    "ko-KR",
    "ky-KG",
    "lv-LV",
    "ln-CD",
    "lt-LT",
    "mk-MK",
    "ms-MY",
    "ml-IN",
    "mt-MT",
    "cmn-Hans-CN",
    "mr-IN",
    "mn-MN",
    "ne-NP",
    "nb-NO",
    "or-IN",
    "pl-PL",
    "pt-BR",
    "pt-PT",
    "pa-IN",
    "pa-Guru-IN",
    "ro-RO",
    "ru-RU",
    "sr-RS",
    "sd-Arab-IN",
    "sk-SK",
    "sl-SI",
    "es-419",
    "es-US",
    "sw-KE",
    "sv-SE",
    "tg-TJ",
    "te-IN",
    "th-TH",
    "tr-TR",
    "uk-UA",
    "uz-UZ",
    "vi-VN",
];

/// The documented code for the caller's language tag, if one is certain: the
/// exact code, or the only documented code for a bare language. A bare tag with
/// several regional codes (`en`, `pt`, `es`) sends no hint and lets the model
/// detect the language, rather than guessing a region.
fn hint(language: &str) -> Option<&'static str> {
    if let Some(code) = LANGUAGE_CODES
        .iter()
        .find(|code| code.eq_ignore_ascii_case(language))
    {
        return Some(code);
    }
    let mut regional = LANGUAGE_CODES.iter().filter(|code| {
        code.split('-')
            .next()
            .is_some_and(|primary| primary.eq_ignore_ascii_case(language))
    });
    match (regional.next(), regional.next()) {
        (Some(code), None) => Some(code),
        _ => None,
    }
}

#[derive(Serialize)]
struct TranscribeBody<'a> {
    model: String,
    input: [AudioInput<'a>; 1],
    generation_config: Value,
}

#[derive(Serialize)]
struct AudioInput<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    mime_type: &'a str,
    data: Base64<'a>,
}

impl GeminiInteractions {
    fn transcribe_body(request: &EngineRequest) -> Result<TranscribeBody<'_>, Refusal> {
        let input = common::input(request)?;
        // Raw PCM needs its `rate` parameter; the other types come without any.
        let kind = input.audio.mime.split(';').next().unwrap_or_default();
        if !FORMATS.contains(&kind) {
            return Err(common::invalid_input());
        }
        if request.media.len() > MAX_INPUT_BYTES || request.decoded_duration_ms > MAX_DURATION_MS {
            return Err(Refusal::new(
                "input_too_large".into(),
                "audio exceeds the transcription input limit".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            ));
        }
        // Vocabulary is incompatible with timestamps and diarization, so keep
        // plain verbatim mode for both biased and unbiased jobs:
        // https://ai.google.dev/gemini-api/docs/transcribe#custom-vocabulary
        let mut config = json!({"mode":{"type":"verbatim"}});
        if let Some(code) = input.language.as_deref().and_then(hint) {
            config["language_codes"] = json!([code]);
        }
        if !request.terms.is_empty() {
            config["custom_vocabulary"] = json!(request
                .terms
                .iter()
                .map(|term| term.text.as_str())
                .collect::<Vec<_>>());
        }
        Ok(TranscribeBody {
            model: format!("models/{}", request.request.model),
            input: [AudioInput {
                kind: "audio",
                mime_type: &input.audio.mime,
                data: Base64(&request.media),
            }],
            generation_config: json!({"transcription_config": config}),
        })
    }

    pub(super) async fn run_transcribe(
        &self,
        request: EngineRequest,
    ) -> Result<EngineReport, Refusal> {
        let body = Self::transcribe_body(&request)?;
        let builder = http::json_with_media(self.client.post(&request.url), &body, &request.media);
        let reply = match http::receive(
            self.authenticated(builder, &request)?,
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
            return Ok(gemini::classify_error(
                &request,
                &reply,
                common::TRANSCRIPTION_FAILURE,
            ));
        }
        let usage = &reply.body["usage"];
        let mut measurements = Vec::new();
        // Google prices audio input but does not publish a text-input rate.
        // Retain text counts as observed instead of inventing a billed rate:
        // https://ai.google.dev/gemini-api/docs/pricing#gemini-3.5-transcribe
        for (modality, role, measure) in [
            ("audio", common::Role::InputAudio, Measure::Billed),
            ("text", common::Role::Input, Measure::Observed),
        ] {
            if let Some(total) = gemini::sum(
                usage["input_tokens_by_modality"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|entry| entry["modality"] == modality)
                    .map(|entry| &entry["tokens"]),
            ) {
                measurements.push(Measurement::new(
                    role,
                    common::Unit::Token,
                    total,
                    measure,
                    Source::VendorReply,
                ));
            }
        }
        // Total input includes audio: only the modality breakdown distinguishes
        // audio input from text input. Missing counts stay absent.
        common::push_number(
            &mut measurements,
            &usage["total_output_tokens"],
            common::Role::Output,
            common::Unit::Token,
        );
        let id = reply
            .request_id
            .or_else(|| reply.body["id"].as_str().map(str::to_owned));
        if reply.body["status"] != "completed" {
            let status = reply.body["status"].as_str();
            return Ok(keep_usage(
                common::error_report(
                    if matches!(status, Some("failed" | "cancelled" | "incomplete")) {
                        common::Outcome::Refused
                    } else {
                        common::Outcome::MalformedReply
                    },
                    common::provider_code(reply.body.pointer("/errors/0/code"))
                        .or_else(|| common::provider_code(reply.body.get("status"))),
                    None,
                    None,
                    request.decoded_duration_ms,
                    common::TRANSCRIPTION_FAILURE,
                ),
                measurements,
                id,
            ));
        }
        let text = reply.body["steps"].as_array().map(|steps| {
            steps
                .iter()
                .filter(|step| step["type"] == "model_output")
                .flat_map(|step| step["content"].as_array().into_iter().flatten())
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part["text"].as_str())
                .collect::<String>()
        });
        Ok(common::transcribe_report(
            text,
            measurements,
            id,
            request.decoded_duration_ms,
        ))
    }
}

#[cfg(test)]
mod tests;
