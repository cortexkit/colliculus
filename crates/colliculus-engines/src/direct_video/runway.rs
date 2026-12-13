use super::Vendor;
use crate::{
    engine::{visual::invalid_request, EngineFailure},
    openai::common::Outcome,
};
use cortexkit_role_media::{
    errors::{Failure, Refusal, RefusalClass},
    jobs::VideoInput,
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::{json, Value};

pub(super) fn body(input: &VideoInput) -> Result<Value, Refusal> {
    if input.prompt.is_empty() || input.prompt.encode_utf16().count() > 1000 {
        return Err(invalid_request("input.prompt"));
    }
    if !(2..=10).contains(&input.duration_s) {
        return Err(invalid_request("input.duration_s"));
    }
    if input.audio == Some(true) {
        return Err(invalid_request("input.audio"));
    }
    if input.resolution.is_some() {
        return Err(invalid_request("input.resolution"));
    }
    let ratio = match input.aspect_ratio.as_deref() {
        None | Some("16:9") => "1280:720",
        Some("9:16") => "720:1280",
        _ => return Err(invalid_request("input.aspect_ratio")),
    };
    Ok(json!({
        "model": "gen4.5",
        "promptText": input.prompt,
        "duration": input.duration_s,
        "ratio": ratio,
        "outputFormat": "mp4",
    }))
}

pub(super) fn completed(vendor: Vendor, reply: &Value) -> Result<bool, EngineFailure> {
    match reply["status"].as_str() {
        Some("PENDING" | "THROTTLED" | "RUNNING") => Ok(false),
        Some("SUCCEEDED") => Ok(true),
        Some("FAILED") => Err(vendor.failure(Outcome::Refused, None)),
        Some("CANCELLED") => Err(EngineFailure::Passthrough(Failure::new(
            "vendor_cancelled".into(),
            RefusalClass::Permanent,
            "Runway cancelled the generation".into(),
        ))),
        _ => Err(vendor.failure(Outcome::MalformedReply, None)),
    }
}

pub(super) fn measurement(reply: &Value) -> Option<Measurement> {
    const MP4_CREDITS_PER_SECOND: u64 = 12;
    // The catalog prices MP4 in seconds. Use the final cost, never estimatedCost,
    // and only convert it when the credits divide evenly by the per-second price.
    let credits = reply.pointer("/cost/credits")?.as_u64()?;
    credits.is_multiple_of(MP4_CREDITS_PER_SECOND).then(|| {
        Measurement::new(
            MeasurementRole::OutputVideo,
            Unit::Second,
            (credits / MP4_CREDITS_PER_SECOND).to_string(),
            Measure::Billed,
            Source::VendorReply,
        )
    })
}
