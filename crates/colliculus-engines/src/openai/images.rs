use super::common;
use crate::engine::{EngineReport, EngineRequest};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::Refusal,
    jobs::{ImageOutput, JobInput, JobOutput},
};
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

const FAILURE: &str = "image provider did not return a usable image";

fn format(mime: Option<&str>) -> Option<(&'static str, &'static str)> {
    match mime {
        None | Some("image/png") => Some(("png", "image/png")),
        Some("image/jpeg") => Some(("jpeg", "image/jpeg")),
        Some("image/webp") => Some(("webp", "image/webp")),
        _ => None,
    }
}

fn dimensions(size: &str) -> Option<(u64, u64)> {
    let (width, height) = size.split_once('x')?;
    let (width, height) = (width.parse().ok()?, height.parse().ok()?);
    (width > 0 && height > 0).then_some((width, height))
}

pub(super) async fn run(
    client: &Client,
    timeout: Duration,
    request: EngineRequest,
) -> Result<EngineReport, Refusal> {
    let JobInput::Image(input) = &request.request.input else {
        return Err(common::invalid_input());
    };
    let (output_format, mime) =
        format(input.format.as_deref()).ok_or_else(common::invalid_input)?;
    let mut body = json!({
        "model":request.request.model,
        "prompt":input.prompt,
        "size":input.size,
        "output_format":output_format,
        "n":1
    });
    if let Some(quality) = &input.quality {
        body["quality"] = json!(quality);
    }
    let mut builder = client.post(&request.url).timeout(timeout).json(&body);
    if let Some(credential) = &request.credential {
        builder = builder.header(&credential.auth.header, common::auth_header(credential)?);
    }
    let reply = match common::receive(builder, request.decoded_duration_ms, FAILURE).await {
        Ok(reply) => reply,
        Err(report) => return Ok(*report),
    };
    if !reply.status.is_success() {
        let code = common::provider_code(reply.body.pointer("/error/code"));
        let status = reply.status.as_u16();
        let outcome = match status {
            _ if request.invalid_key_matches(status, &reply.body, status == 401) => {
                common::Outcome::CredentialInvalid
            }
            429 if code.as_deref() == Some("insufficient_quota") => common::Outcome::Billing,
            429 => common::Outcome::RateLimited,
            400..=499 => common::Outcome::Refused,
            _ => common::Outcome::Unavailable,
        };
        let hint = reply
            .headers
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(common::seconds_to_ms);
        return Ok(common::error_report(
            outcome,
            code,
            hint,
            reply.request_id,
            request.decoded_duration_ms,
            FAILURE,
        ));
    }

    let mut measurements = Vec::new();
    common::push_number(
        &mut measurements,
        &reply.body["usage"]["input_tokens_details"]["text_tokens"],
        common::Role::Input,
        common::Unit::Token,
    );
    common::push_number(
        &mut measurements,
        &reply.body["usage"]["input_tokens_details"]["image_tokens"],
        common::Role::InputImage,
        common::Unit::Token,
    );
    common::push_number(
        &mut measurements,
        &reply.body["usage"]["output_tokens"],
        common::Role::OutputImage,
        common::Unit::Token,
    );
    let failed = |outcome| {
        EngineReport::new(
            Err(common::failure(outcome, None, None, FAILURE)),
            Some(measurements.clone()),
            reply.request_id.clone(),
            request.decoded_duration_ms,
        )
    };
    if reply
        .body
        .get("output_format")
        .is_some_and(|value| value.as_str() != Some(output_format))
    {
        return Ok(failed(common::Outcome::MalformedReply));
    }
    let Some(data) = reply.body["data"].as_array() else {
        return Ok(failed(common::Outcome::MalformedReply));
    };
    if data.is_empty() {
        return Ok(failed(common::Outcome::EmptyResult));
    }
    let size = reply.body["size"].as_str().unwrap_or(&input.size);
    let Some((width, height)) = dimensions(size) else {
        return Ok(failed(common::Outcome::MalformedReply));
    };
    let mut images = Vec::new();
    for image in data {
        // GPT Image returns base64, not result URLs. Never fetch a reply-supplied URL.
        let Some(bytes) = image
            .get("b64_json")
            .and_then(Value::as_str)
            .and_then(|data| STANDARD.decode(data).ok())
        else {
            return Ok(failed(common::Outcome::MalformedReply));
        };
        if bytes.is_empty() {
            return Ok(failed(common::Outcome::EmptyResult));
        }
        images.push(
            common::inline_media(mime, &bytes)
                .with_width(width)
                .with_height(height),
        );
    }
    Ok(common::success_report(
        JobOutput::Image(ImageOutput::new(images)),
        measurements,
        reply.request_id,
        request.decoded_duration_ms,
    ))
}
