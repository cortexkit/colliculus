use super::*;
use cortexkit_role_media::{
    jobs::{ImageOutput, JobInput, JobOutput, SynthesizeOutput},
    objects::MediaValue,
    usage::Measurement,
};

const SYNTHESIS_FAILURE: &str = "speech provider did not return usable audio";
const IMAGE_FAILURE: &str = "image provider did not return usable images";

impl Gemini {
    fn media_body(&self, request: &EngineRequest) -> Result<(Value, &'static str), Refusal> {
        let (text, mut config, message) = match &request.request.input {
            JobInput::Synthesize(input) => (
                &input.text,
                json!({
                    "responseModalities": ["AUDIO"],
                    "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": input.voice}}}
                }),
                SYNTHESIS_FAILURE,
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
        ))
    }

    pub(super) async fn run_media(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let (body, message) = self.media_body(&request)?;
        let mut builder = self
            .client
            .post(&request.url)
            .timeout(self.timeout)
            .json(&body);
        if let Some(credential) = &request.credential {
            builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
        }
        let reply = match common::receive(builder, request.decoded_duration_ms, message).await {
            Ok(reply) => reply,
            Err(report) => return Ok(*report),
        };
        if !reply.status.is_success() {
            return Ok(classify_error(&request, &reply, message));
        }
        Ok(media_report(&request, reply, message))
    }
}

fn media_report(request: &EngineRequest, reply: common::Reply, message: &str) -> EngineReport {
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

pub(crate) fn decoded_image(mime: &str, bytes: &[u8]) -> Option<MediaValue> {
    let (width, height) = match mime {
        "image/png" if bytes.get(..16)? == b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR" => (
            u32::from_be_bytes(bytes.get(16..20)?.try_into().ok()?),
            u32::from_be_bytes(bytes.get(20..24)?.try_into().ok()?),
        ),
        "image/jpeg" => jpeg_dimensions(bytes)?,
        "image/webp" => webp_dimensions(bytes)?,
        _ => return None,
    };
    if width == 0 || height == 0 {
        return None;
    }
    Some(
        common::inline_media(mime, bytes)
            .with_width(u64::from(width))
            .with_height(u64::from(height)),
    )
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
    let wav = common::pcm_wav(bytes, rate, 1, 16)?;
    Some(common::inline_media("audio/wav", &wav))
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(..2)? != [0xff, 0xd8] {
        return None;
    }
    let mut position = 2;
    while bytes.get(position) == Some(&0xff) {
        while bytes.get(position) == Some(&0xff) {
            position += 1;
        }
        let marker = *bytes.get(position)?;
        position += 1;
        if matches!(marker, 0xd9 | 0xda) {
            return None;
        }
        if matches!(marker, 0x01 | 0xd0..=0xd7) {
            continue;
        }
        let length =
            u16::from_be_bytes(bytes.get(position..position + 2)?.try_into().ok()?) as usize;
        if length < 2 {
            return None;
        }
        let segment = bytes.get(position..position + length)?;
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
            return Some((
                u32::from(u16::from_be_bytes(segment.get(5..7)?.try_into().ok()?)),
                u32::from(u16::from_be_bytes(segment.get(3..5)?.try_into().ok()?)),
            ));
        }
        position += length;
    }
    None
}

fn webp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.get(..4)? != b"RIFF" || bytes.get(8..12)? != b"WEBP" {
        return None;
    }
    match bytes.get(12..16)? {
        b"VP8X" => {
            let width = bytes.get(24..27)?;
            let height = bytes.get(27..30)?;
            Some((
                u32::from_le_bytes([width[0], width[1], width[2], 0]) + 1,
                u32::from_le_bytes([height[0], height[1], height[2], 0]) + 1,
            ))
        }
        b"VP8L" if *bytes.get(20)? == 0x2f => {
            let bits = u32::from_le_bytes(bytes.get(21..25)?.try_into().ok()?);
            Some(((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1))
        }
        b"VP8 " if bytes.get(23..26)? == [0x9d, 0x01, 0x2a] => Some((
            u32::from(u16::from_le_bytes(bytes.get(26..28)?.try_into().ok()?) & 0x3fff),
            u32::from(u16::from_le_bytes(bytes.get(28..30)?.try_into().ok()?) & 0x3fff),
        )),
        _ => None,
    }
}
