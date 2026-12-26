use super::*;
use crate::engine::visual::decoded_image;
use cortexkit_role_media::{
    jobs::{ImageOutput, JobInput, JobOutput, SynthesizeOutput},
    objects::MediaValue,
    usage::Measurement,
};

const SYNTHESIS_FAILURE: &str = "speech provider did not return usable audio";
const IMAGE_FAILURE: &str = "image provider did not return usable images";

impl Gemini {
    fn media_body(&self, request: &EngineRequest) -> Result<(Value, &'static str, usize), Refusal> {
        let (text, mut config, message, limit) = match &request.request.input {
            JobInput::Synthesize(input) => (
                &input.text,
                json!({
                    "responseModalities": ["AUDIO"],
                    "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": input.voice}}}
                }),
                SYNTHESIS_FAILURE,
                http::SPEECH_BYTES,
            ),
            JobInput::Image(input) => {
                let ratio = input
                    .aspect_ratio
                    .as_ref()
                    .or(input.size.as_ref())
                    .ok_or_else(common::invalid_input)?;
                let mut image_config = json!({"aspectRatio": ratio});
                if let Some(size) = input.resolution.as_ref().or(input.quality.as_ref()) {
                    image_config["imageSize"] = json!(size);
                }
                if !matches!(input.format.as_deref(), None | Some("image/jpeg")) {
                    return Err(common::invalid_input());
                }
                // Nano Banana 3 can choose PNG for transparent prompts. Force an
                // opaque background on that model to keep the declared JPEG output.
                if self.opaque_image_background {
                    image_config["background"] = json!("OPAQUE");
                }
                (
                    &input.prompt,
                    json!({"responseModalities": ["TEXT", "IMAGE"], "imageConfig": image_config}),
                    IMAGE_FAILURE,
                    http::IMAGE_BYTES,
                )
            }
            _ => return Err(common::invalid_input()),
        };
        if let Some(level) = &self.thinking_level {
            config["thinkingConfig"] = json!({"thinkingLevel": level});
        }
        Ok((
            json!({"contents": [{"role": "user", "parts": [{"text": text}]}], "generationConfig": config}),
            message,
            limit,
        ))
    }

    pub(super) async fn run_media(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let (body, message, limit) = self.media_body(&request)?;
        let mut builder = self
            .client
            .post(&request.url)
            .timeout(self.timeout)
            .json(&body);
        if let Some(credential) = &request.credential {
            builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
        }
        let reply = match http::receive(builder, limit, request.decoded_duration_ms, message).await
        {
            Ok(reply) => reply,
            Err(report) => return Ok(*report),
        };
        if !reply.status.is_success() {
            return Ok(classify_error(&request, &reply, message));
        }
        Ok(media_report(&request, reply, message))
    }
}

fn media_report(request: &EngineRequest, reply: http::Reply, message: &str) -> EngineReport {
    let (measurements, malformed_usage) = measurements(&reply.body["usageMetadata"]);
    let blocked = common::provider_code(reply.body.pointer("/promptFeedback/blockReason"));
    let finish = common::provider_code(reply.body.pointer("/candidates/0/finishReason"));
    let failure = if let Some(reason) = blocked {
        Some((common::Outcome::Refused, Some(reason)))
    } else if let Some(reason) = finish.as_ref().filter(|reason| reason.as_str() != "STOP") {
        Some((common::Outcome::Refused, Some(reason.clone())))
    } else if malformed_usage {
        Some((common::Outcome::MalformedReply, None))
    } else {
        None
    };
    let outcome = if let Some((outcome, code)) = failure {
        Err(common::failure(outcome, code, None, message))
    } else {
        decode_output(request, &reply.body).map_err(|outcome| {
            let outcome = if outcome == common::Outcome::EmptyResult && finish.is_none() {
                common::Outcome::MalformedReply
            } else {
                outcome
            };
            common::failure(outcome, None, None, message)
        })
    };
    let id = reply
        .request_id
        .or_else(|| reply.body["responseId"].as_str().map(str::to_owned));
    EngineReport::new(outcome, Some(measurements), id, request.decoded_duration_ms)
}

fn measurements(usage: &Value) -> (Vec<Measurement>, bool) {
    let mut measurements = Vec::new();
    common::push_number(
        &mut measurements,
        &usage["promptTokenCount"],
        common::Role::Input,
        common::Unit::Token,
    );
    let mut malformed = false;
    let details = usage["candidatesTokensDetails"].as_array();
    let mut output = Vec::new();
    if let Some(details) = details {
        for entry in details {
            match entry["modality"].as_str() {
                Some("TEXT") => output.push(&entry["tokenCount"]),
                Some("AUDIO" | "IMAGE") => {}
                // An unknown billed modality cannot be silently priced as text.
                _ => malformed = true,
            }
        }
        for (modality, role) in [
            ("AUDIO", common::Role::OutputAudio),
            ("IMAGE", common::Role::OutputImage),
        ] {
            if let Some(total) = super::sum(
                details
                    .iter()
                    .filter(|entry| entry["modality"] == modality)
                    .map(|entry| &entry["tokenCount"]),
            ) {
                common::push_quantity(&mut measurements, total, role, common::Unit::Token);
            }
        }
    } else if common::quantity(&usage["candidatesTokenCount"])
        .is_some_and(|quantity| quantity != "0")
    {
        malformed = true;
    }
    output.push(&usage["thoughtsTokenCount"]);
    if let Some(total) = super::sum(output) {
        common::push_quantity(
            &mut measurements,
            total,
            common::Role::Output,
            common::Unit::Token,
        );
    }
    (measurements, malformed)
}

fn decode_output(request: &EngineRequest, reply: &Value) -> Result<JobOutput, common::Outcome> {
    let parts = reply
        .pointer("/candidates/0/content/parts")
        .and_then(Value::as_array);
    let mut media = Vec::new();
    for part in parts
        .into_iter()
        .flatten()
        .filter(|part| part["thought"] != true)
    {
        if part.get("fileData").is_some() {
            // Generated media must be inline. Never send a key to a reply-supplied URL.
            return Err(common::Outcome::MalformedReply);
        }
        let Some(inline) = part.get("inlineData") else {
            continue;
        };
        let mime = inline["mimeType"]
            .as_str()
            .ok_or(common::Outcome::MalformedReply)?;
        let bytes = inline["data"]
            .as_str()
            .and_then(|data| STANDARD.decode(data).ok())
            .filter(|bytes| !bytes.is_empty())
            .ok_or(common::Outcome::MalformedReply)?;
        let value = match &request.request.input {
            JobInput::Synthesize(_) => audio(mime, &bytes),
            JobInput::Image(_) => decoded_image(mime, &bytes),
            _ => None,
        }
        .ok_or(common::Outcome::MalformedReply)?;
        media.push(value);
    }
    if media.is_empty() {
        return Err(common::Outcome::EmptyResult);
    }
    match &request.request.input {
        JobInput::Synthesize(_) if media.len() == 1 => Ok(JobOutput::Synthesize(
            SynthesizeOutput::new(media.remove(0)),
        )),
        JobInput::Image(_) => Ok(JobOutput::Image(ImageOutput::new(media))),
        _ => Err(common::Outcome::MalformedReply),
    }
}

fn audio(mime: &str, bytes: &[u8]) -> Option<MediaValue> {
    let mut parts = mime.split(';').map(str::trim);
    let kind = parts.next()?;
    if matches!(kind, "audio/wav" | "audio/mpeg") {
        return Some(common::inline_media(kind, bytes));
    }
    if !kind.eq_ignore_ascii_case("audio/l16") && !kind.eq_ignore_ascii_case("audio/pcm") {
        return None;
    }
    let mut rate = None;
    for parameter in parts {
        let (name, value) = parameter.split_once('=')?;
        match name {
            "rate" if rate.is_none() => rate = Some(value.parse::<u32>().ok()?),
            "codec" if value == "pcm" => {}
            "channels" if value == "1" => {}
            _ => return None,
        }
    }
    // The documented PCM is mono, 16-bit; its rate belongs to the reply, not a default.
    let rate = rate?;
    let wav = common::pcm_wav(bytes, rate)?;
    Some(common::inline_media("audio/wav", &wav))
}
