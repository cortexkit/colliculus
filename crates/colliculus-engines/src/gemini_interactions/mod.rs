//! Transcription and video generation through Gemini Interactions.

use crate::{
    engine::{Engine, EngineReport, EngineRequest},
    gemini,
    openai::common,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput, VideoOutput},
    usage::Measurement,
};
use reqwest::{Client, RequestBuilder, Url};
use serde_json::{json, Value};
use std::time::Duration;

const FAILURE: &str = "video provider did not return usable video";

mod transcribe;

pub struct GeminiInteractions {
    client: Client,
    timeout: Duration,
    poll_interval: Duration,
}

impl Default for GeminiInteractions {
    fn default() -> Self {
        Self::new()
    }
}

impl GeminiInteractions {
    pub fn new() -> Self {
        Self {
            client: common::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(5),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    fn body(request: &EngineRequest) -> Result<Value, Refusal> {
        let JobInput::Video(input) = &request.request.input else {
            return Err(invalid_input());
        };
        let resolution = input.resolution.as_deref().unwrap_or("720p");
        if input.format.as_deref().unwrap_or("video/mp4") != "video/mp4"
            || !(3..=15).contains(&input.duration_s)
            || !matches!(resolution, "360p" | "720p" | "1080p" | "4k")
            || input.references.as_ref().is_some_and(|r| !r.is_empty())
        {
            return Err(invalid_input());
        }
        // VideoResponseFormat has no MIME selector: video output is MP4. Explicit
        // inline delivery avoids a second file-processing lifecycle for URI delivery.
        Ok(json!({
            "model": request.request.model,
            "input": input.prompt,
            "background": true,
            "response_format": {
                "type": "video", "delivery": "inline", "aspect_ratio": "16:9",
                "resolution": resolution, "duration": format!("{}s", input.duration_s)
            }
        }))
    }

    fn authenticated(
        &self,
        builder: RequestBuilder,
        request: &EngineRequest,
    ) -> Result<RequestBuilder, Refusal> {
        let builder = builder.timeout(self.timeout);
        match &request.credential {
            Some(credential) => {
                Ok(builder.header(&credential.auth.header, common::auth_header(credential)?))
            }
            None => Ok(builder),
        }
    }

    async fn video_bytes(
        &self,
        request: &EngineRequest,
        uri: &str,
    ) -> Result<Result<Vec<u8>, EngineReport>, Refusal> {
        let response = match self
            .authenticated(self.client.get(uri), request)?
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return Ok(Err(report(request, common::Outcome::Unavailable, None))),
        };
        let status = response.status();
        let headers = response.headers().clone();
        let request_id = headers
            .get("x-goog-request-id")
            .or_else(|| headers.get("x-request-id"))
            .and_then(|id| id.to_str().ok())
            .map(str::to_owned);
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(_) => return Ok(Err(report(request, common::Outcome::Unavailable, None))),
        };
        if !status.is_success() {
            let reply = common::Reply {
                status,
                headers,
                body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
                request_id,
            };
            return Ok(Err(gemini::classify_error(request, &reply, FAILURE)));
        }
        Ok(Ok(bytes.to_vec()))
    }
}

#[async_trait]
impl Engine for GeminiInteractions {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        if matches!(request.request.input, JobInput::Transcribe(_)) {
            return self.run_transcribe(request).await;
        }
        let body = Self::body(&request)?;
        let mut builder = self.client.post(&request.url).json(&body);
        let mut measurements = Vec::new();
        let mut vendor_id = None;
        let mut interaction_id = None::<String>;
        loop {
            let reply = match common::receive(
                self.authenticated(builder, &request)?,
                request.decoded_duration_ms,
                FAILURE,
            )
            .await
            {
                Ok(reply) => reply,
                Err(report) => return Ok(keep_usage(*report, measurements, vendor_id)),
            };
            vendor_id = reply.request_id.clone().or(vendor_id);
            if !reply.status.is_success() {
                return Ok(keep_usage(
                    gemini::classify_error(&request, &reply, FAILURE),
                    measurements,
                    vendor_id,
                ));
            }
            let (usage, malformed_usage) = usage(&reply.body["usage"]);
            // Poll usage is cumulative, not an additional charge per poll. A reply
            // without usage must not erase measurements from an earlier reply.
            if !reply.body["usage"].is_null() {
                measurements = usage;
            }
            if let Some(id) = reply.body.get("id") {
                let Some(id) = id.as_str().filter(|id| valid_id(id)) else {
                    return Ok(keep_usage(
                        report(&request, common::Outcome::MalformedReply, None),
                        measurements,
                        vendor_id,
                    ));
                };
                if interaction_id
                    .as_ref()
                    .is_some_and(|previous| previous != id)
                {
                    return Ok(keep_usage(
                        report(&request, common::Outcome::MalformedReply, None),
                        measurements,
                        vendor_id,
                    ));
                }
                interaction_id = Some(id.into());
            }
            let id = vendor_id.clone().or_else(|| interaction_id.clone());
            let status = reply.body["status"].as_str();
            if malformed_usage {
                return Ok(keep_usage(
                    report(&request, common::Outcome::MalformedReply, None),
                    measurements,
                    id,
                ));
            }
            match status {
                Some("in_progress") if interaction_id.is_some() => {
                    tokio::time::sleep(self.poll_interval).await;
                    // Appending to the complete create URL preserves its path
                    // prefix; URL::join would discard it for an absolute path.
                    builder = self.client.get(format!(
                        "{}/{}",
                        request.url.trim_end_matches('/'),
                        interaction_id.as_deref().unwrap()
                    ));
                }
                Some("completed") => {
                    let videos: Vec<_> = reply.body["steps"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|step| step["type"] == "model_output")
                        .flat_map(|step| step["content"].as_array().into_iter().flatten())
                        .filter(|content| content["type"] == "video")
                        .collect();
                    let outcome = match videos.as_slice() {
                        [] => common::Outcome::EmptyResult,
                        [video] if video["mime_type"] == "video/mp4" => {
                            if video.get("uri").is_some_and(|uri| {
                                !uri.as_str().is_some_and(|uri| safe_uri(&request.url, uri))
                            }) {
                                return Ok(keep_usage(
                                    report(&request, common::Outcome::MalformedReply, None),
                                    measurements,
                                    id,
                                ));
                            }
                            let bytes = if let Some(data) = video["data"].as_str() {
                                STANDARD.decode(data).ok()
                            } else if let Some(uri) = video["uri"].as_str() {
                                match self.video_bytes(&request, uri).await? {
                                    Ok(bytes) => Some(bytes),
                                    Err(report) => return Ok(keep_usage(report, measurements, id)),
                                }
                            } else {
                                None
                            };
                            if let Some((bytes, (width, height, duration))) = bytes
                                .as_deref()
                                .and_then(|bytes| mp4_metadata(bytes).map(|m| (bytes, m)))
                            {
                                let media = common::inline_media("video/mp4", bytes)
                                    .with_width(width)
                                    .with_height(height)
                                    .with_duration_ms(duration);
                                return Ok(common::success_report(
                                    JobOutput::Video(VideoOutput::new(media)),
                                    measurements,
                                    id,
                                    request.decoded_duration_ms,
                                ));
                            }
                            common::Outcome::MalformedReply
                        }
                        _ => common::Outcome::MalformedReply,
                    };
                    return Ok(keep_usage(
                        report(&request, outcome, None),
                        measurements,
                        id,
                    ));
                }
                Some(
                    "failed"
                    | "cancelled"
                    | "incomplete"
                    | "requires_action"
                    | "requires_continuation",
                ) => {
                    let code = common::provider_code(reply.body.pointer("/errors/0/code"))
                        .or_else(|| common::provider_code(reply.body.get("status")));
                    return Ok(keep_usage(
                        report(&request, common::Outcome::Refused, code),
                        measurements,
                        id,
                    ));
                }
                _ => {
                    return Ok(keep_usage(
                        report(&request, common::Outcome::MalformedReply, None),
                        measurements,
                        id,
                    ));
                }
            }
        }
    }
}

fn invalid_input() -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "expected supported video input".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

fn report(request: &EngineRequest, outcome: common::Outcome, code: Option<String>) -> EngineReport {
    common::error_report(
        outcome,
        code,
        None,
        None,
        request.decoded_duration_ms,
        FAILURE,
    )
}

fn keep_usage(
    mut report: EngineReport,
    measurements: Vec<Measurement>,
    id: Option<String>,
) -> EngineReport {
    report.measurements = Some(measurements);
    report.vendor_request_id = report.vendor_request_id.or(id);
    // Apply the vendor request ID bound even when the fallback ID came from a reply body.
    EngineReport::new(
        report.outcome,
        report.measurements,
        report.vendor_request_id,
        report.decoded_duration_ms,
    )
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn safe_uri(create: &str, uri: &str) -> bool {
    let (Ok(create), Ok(uri)) = (Url::parse(create), Url::parse(uri)) else {
        return false;
    };
    let prefix = create
        .path()
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/"));
    uri.origin() == create.origin()
        && uri.username().is_empty()
        && uri.password().is_none()
        && uri.fragment().is_none()
        && prefix.is_some_and(|prefix| uri.path().starts_with(&prefix))
}

fn tokens(value: &Value) -> Option<u64> {
    common::quantity(value)?.parse().ok()
}

fn usage(usage: &Value) -> (Vec<Measurement>, bool) {
    let mut measurements = Vec::new();
    common::push_number(
        &mut measurements,
        &usage["total_input_tokens"],
        common::Role::Input,
        common::Unit::Token,
    );
    let mut malformed = tokens(&usage["total_output_tokens"]).is_some_and(|total| total > 0)
        && usage["output_tokens_by_modality"]
            .as_array()
            .is_none_or(|entries| entries.is_empty());
    for (modality, role) in [
        ("text", common::Role::Output),
        ("audio", common::Role::OutputAudio),
        ("image", common::Role::OutputImage),
        ("video", common::Role::OutputVideo),
    ] {
        let mut total = if modality == "text" {
            tokens(&usage["total_thought_tokens"])
        } else {
            None
        };
        for entry in usage["output_tokens_by_modality"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|entry| entry["modality"] == modality)
        {
            if let Some(count) = tokens(&entry["tokens"]) {
                match total.unwrap_or(0).checked_add(count) {
                    Some(count) => total = Some(count),
                    None => malformed = true,
                }
            }
        }
        if let Some(total) = total {
            common::push_quantity(
                &mut measurements,
                total.to_string(),
                role,
                common::Unit::Token,
            );
        }
    }
    (measurements, malformed)
}

// MP4 timing and dimensions belong to the returned object, not the requested
// settings: prompts can otherwise leave stored metadata describing a different clip.
fn mp4_metadata(bytes: &[u8]) -> Option<(u64, u64, u64)> {
    if mp4_box(bytes, b"ftyp")?.len() < 8 || mp4_box(bytes, b"mdat")?.is_empty() {
        return None;
    }
    let moov = mp4_box(bytes, b"moov")?;
    let header = mp4_box(moov, b"mvhd")?;
    let (scale, duration) = match *header.first()? {
        0 => (be32(header, 12)?, u64::from(be32(header, 16)?)),
        1 => (be32(header, 20)?, be64(header, 24)?),
        _ => return None,
    };
    let duration = duration.checked_mul(1000)?.checked_div(u64::from(scale))?;
    let mut tracks = moov;
    while let Some((kind, track, rest)) = next_box(tracks) {
        tracks = rest;
        if kind != b"trak" {
            continue;
        }
        let media = mp4_box(track, b"mdia")?;
        let handler = mp4_box(media, b"hdlr")?;
        if handler.get(8..12)? != b"vide" {
            continue;
        }
        let header = mp4_box(track, b"tkhd")?;
        let offset = match *header.first()? {
            0 => 76,
            1 => 88,
            _ => return None,
        };
        let width = u64::from(be32(header, offset)? >> 16);
        let height = u64::from(be32(header, offset + 4)? >> 16);
        return (width > 0 && height > 0 && duration > 0).then_some((width, height, duration));
    }
    None
}

fn be32(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        bytes.get(offset..offset.checked_add(4)?)?.try_into().ok()?,
    ))
}

fn be64(bytes: &[u8], offset: usize) -> Option<u64> {
    Some(u64::from_be_bytes(
        bytes.get(offset..offset.checked_add(8)?)?.try_into().ok()?,
    ))
}

fn next_box(bytes: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let short = be32(bytes, 0)?;
    let kind = bytes.get(4..8)?;
    let (length, header) = match short {
        0 => (bytes.len(), 8),
        1 => (usize::try_from(be64(bytes, 8)?).ok()?, 16),
        length => (usize::try_from(length).ok()?, 8),
    };
    if length < header {
        return None;
    }
    Some((kind, bytes.get(header..length)?, bytes.get(length..)?))
}

fn mp4_box<'a>(mut bytes: &'a [u8], wanted: &[u8]) -> Option<&'a [u8]> {
    while let Some((kind, contents, rest)) = next_box(bytes) {
        if kind == wanted {
            return Some(contents);
        }
        bytes = rest;
    }
    None
}

#[cfg(test)]
mod tests;
