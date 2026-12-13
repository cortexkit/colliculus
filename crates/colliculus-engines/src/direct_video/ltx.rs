use super::Vendor;
use crate::{
    engine::{
        visual::{billed, invalid_request},
        EngineFailure,
    },
    openai::common::Outcome,
};
use cortexkit_role_media::{
    errors::Refusal,
    jobs::VideoInput,
    usage::{Measurement, MeasurementRole, Unit},
};
use serde_json::{json, Value};

const RESOLUTIONS: [(&str, [&str; 4]); 5] = [
    ("16:9", ["1280x720", "1920x1080", "2560x1440", "3840x2160"]),
    ("9:16", ["720x1280", "1080x1920", "1440x2560", "2160x3840"]),
    ("1:1", ["720x720", "1080x1080", "1440x1440", "2160x2160"]),
    ("3:2", ["1080x720", "1620x1080", "2160x1440", "3240x2160"]),
    ("2:3", ["720x1080", "1080x1620", "1440x2160", "2160x3240"]),
];

pub(crate) fn resolution(input: &VideoInput) -> Result<&'static str, Refusal> {
    let aspect = input.aspect_ratio.as_deref();
    if aspect.is_some_and(|aspect| !RESOLUTIONS.iter().any(|(ratio, _)| *ratio == aspect)) {
        return Err(invalid_request("input.aspect_ratio"));
    }
    if let Some(size) = &input.resolution {
        let (ratio, resolution) = RESOLUTIONS
            .iter()
            .find_map(|(ratio, sizes)| {
                sizes
                    .iter()
                    .find(|candidate| **candidate == size)
                    .map(|size| (*ratio, *size))
            })
            .ok_or_else(|| invalid_request("input.resolution"))?;
        if aspect.is_some_and(|aspect| aspect != ratio) {
            return Err(invalid_request("input.aspect_ratio"));
        }
        return Ok(resolution);
    }

    // Each ratio's first size is the least expensive band. The same choice is
    // used in the submit body and the catalog selector when size is omitted.
    RESOLUTIONS
        .iter()
        .find(|(ratio, _)| *ratio == aspect.unwrap_or("16:9"))
        .map(|(_, sizes)| sizes[0])
        .ok_or_else(|| invalid_request("input.aspect_ratio"))
}

pub(super) fn body(input: &VideoInput) -> Result<Value, Refusal> {
    if input.prompt.is_empty() {
        return Err(invalid_request("input.prompt"));
    }
    if !matches!(input.duration_s, 6 | 8 | 10) {
        return Err(invalid_request("input.duration_s"));
    }
    Ok(json!({
        "model": "ltx-2-5-pro",
        "prompt": input.prompt,
        "duration": input.duration_s,
        "resolution": resolution(input)?,
        "generate_audio": input.audio.unwrap_or(true),
    }))
}

pub(super) fn completed(vendor: Vendor, reply: &Value) -> Result<bool, EngineFailure> {
    match reply["status"].as_str() {
        Some("pending" | "processing") => Ok(false),
        Some("completed") => Ok(true),
        Some("failed") => {
            let outcome = match reply.pointer("/error/type").and_then(Value::as_str) {
                Some("insufficient_funds_error") => Outcome::Billing,
                _ => Outcome::Refused,
            };
            Err(vendor.failure(outcome, None))
        }
        _ => Err(vendor.failure(Outcome::MalformedReply, None)),
    }
}

pub(super) fn measurement(duration_s: u64) -> Measurement {
    // Only fixed durations are submitted, not provider-selected auto duration.
    billed(MeasurementRole::OutputVideo, Unit::Second, duration_s)
}
