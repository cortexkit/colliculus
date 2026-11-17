use super::*;
use cortexkit_role_media::usage::{Measure, Source};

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
    "audio/alaw",
    "audio/mulaw",
    "audio/webm",
];
// Inline requests have a 100 MB payload limit. Base64 expands 70 MiB of audio
// to about 97.9 MB, leaving room for JSON and the bounded vocabulary:
// https://ai.google.dev/gemini-api/docs/file-input-methods#inline-data
const MAX_INPUT_BYTES: usize = 70 * 1024 * 1024;
const MAX_DURATION_MS: u64 = 3_600_000;

impl GeminiInteractions {
    fn transcribe_body(request: &EngineRequest) -> Result<Value, Refusal> {
        let input = common::input(request)?;
        if !FORMATS.contains(&input.audio.mime.as_str()) {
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
        if let Some(language) = &input.language {
            config["language_codes"] = json!([language]);
        }
        if !request.terms.is_empty() {
            config["custom_vocabulary"] = json!(request
                .terms
                .iter()
                .map(|term| term.text.as_str())
                .collect::<Vec<_>>());
        }
        Ok(json!({
            "model":format!("models/{}", request.request.model),
            "input":[{"type":"audio", "mime_type":input.audio.mime,
                "data":STANDARD.encode(&request.media)}],
            "generation_config":{"transcription_config":config}
        }))
    }

    pub(super) async fn run_transcribe(
        &self,
        request: EngineRequest,
    ) -> Result<EngineReport, Refusal> {
        let body = Self::transcribe_body(&request)?;
        let builder = self.authenticated(self.client.post(&request.url).json(&body), &request)?;
        let reply = match common::receive(
            builder,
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
