use super::{queue::failure, Fal};
use crate::{
    engine::{
        common::Outcome,
        http::{IMAGE_BYTES, VIDEO_BYTES},
        polled,
        visual::{billed, decoded_image, invalid_request, video_output},
        CancelSlot, EngineReport, EngineRequest,
    },
    rows::{price_selectors, Family},
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{ImageInput, ImageOutput, JobInput, JobOutput, VideoInput},
    usage::{Measurement, MeasurementRole, Unit},
};
use serde_json::{json, Value};
use std::sync::Arc;

const FLUX_RATIOS: &[&str] = &[
    "21:9", "2:1", "16:9", "3:2", "7:5", "4:3", "5:4", "1:1", "4:5", "3:4", "5:7", "2:3", "9:16",
    "1:2",
];

pub(crate) fn flux_resolution(input: &ImageInput) -> &str {
    input.resolution.as_deref().unwrap_or("1k")
}

struct Generation {
    body: Value,
    result_url: &'static str,
    mime: &'static str,
    cap: usize,
    measurement: Measurement,
}

fn flux(input: &ImageInput) -> Result<Generation, Refusal> {
    if input.size.is_some() {
        return Err(invalid_request("input.size"));
    }
    let ratio = input
        .aspect_ratio
        .as_deref()
        .filter(|ratio| FLUX_RATIOS.contains(ratio))
        .ok_or_else(|| invalid_request("input.aspect_ratio"))?;
    let resolution = flux_resolution(input);
    if !matches!(resolution, "768sq" | "1k" | "1.5k" | "2k" | "4k") {
        return Err(invalid_request("input.resolution"));
    }
    if input.quality.is_some() {
        return Err(invalid_request("input.quality"));
    }
    if input
        .references
        .as_ref()
        .is_some_and(|references| !references.is_empty())
    {
        return Err(invalid_request("input.references"));
    }
    let (format, mime) = match input.format.as_deref() {
        None | Some("image/jpeg") => ("jpeg", "image/jpeg"),
        Some("image/png") => ("png", "image/png"),
        _ => return Err(invalid_request("input.format")),
    };
    Ok(Generation {
        body: json!({
            "prompt": input.prompt, "aspect_ratio": ratio, "resolution": resolution,
            "output_format": format,
        }),
        result_url: "/images/0/url",
        mime,
        cap: IMAGE_BYTES,
        measurement: billed(MeasurementRole::OutputImage, Unit::Image, 1),
    })
}

fn kling(
    input: &VideoInput,
    start_image: bool,
    media: Option<&[u8]>,
) -> Result<Generation, Refusal> {
    if input.resolution.is_some() {
        return Err(invalid_request("input.resolution"));
    }
    if !matches!(input.format.as_deref(), None | Some("video/mp4")) {
        return Err(invalid_request("input.format"));
    }
    let references = input.references.as_deref().unwrap_or_default();
    if references.len() != usize::from(start_image) {
        if start_image {
            return Err(Refusal::new(
                "invalid_params".into(),
                "This model requires exactly one start picture".into(),
                RefusalDetail::new(RefusalClass::Permanent)
                    .with_members([("field".into(), json!("input.references"))].into()),
            ));
        }
        return Err(invalid_request("input.references"));
    }
    let mut body = json!({
        "prompt": input.prompt, "duration": input.duration_s.to_string(),
        "generate_audio": input.audio.unwrap_or(false),
    });
    if let [picture] = references {
        if input.aspect_ratio.is_some() {
            return Err(invalid_request("input.aspect_ratio"));
        }
        if !matches!(
            picture.mime.as_str(),
            "image/png" | "image/jpeg" | "image/webp"
        ) {
            return Err(invalid_request("input.references[0].mime"));
        }
        // A saved queue job only needs its ticket, not the input bytes. A new job
        // sends the picture in the request so it never needs a public upload URL.
        if let Some(bytes) = media {
            if bytes.is_empty() || u64::try_from(bytes.len()).ok() != Some(picture.bytes) {
                return Err(invalid_request("input.references[0]"));
            }
            body["start_image_url"] = json!(format!(
                "data:{};base64,{}",
                picture.mime,
                STANDARD.encode(bytes)
            ));
        }
    } else {
        let ratio = input.aspect_ratio.as_deref().unwrap_or("16:9");
        if !matches!(ratio, "16:9" | "9:16" | "1:1") {
            return Err(invalid_request("input.aspect_ratio"));
        }
        body["aspect_ratio"] = json!(ratio);
    }
    Ok(Generation {
        body,
        result_url: "/video/url",
        mime: "video/mp4",
        cap: VIDEO_BYTES,
        measurement: billed(MeasurementRole::OutputVideo, Unit::Second, input.duration_s),
    })
}

impl Fal {
    pub(super) async fn generate(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let generation = match &request.request.input {
            JobInput::Image(input) => flux(input)?,
            JobInput::Video(input) => {
                let resumed = request
                    .vendor_job
                    .as_ref()
                    .and_then(|job| job.saved())
                    .is_some();
                kling(
                    input,
                    self.start_image,
                    (!resumed).then_some(request.media.as_slice()),
                )?
            }
            _ => return Err(invalid_request("input")),
        };
        let credential = request.credential.ok_or_else(|| {
            Refusal::new(
                "credential_scope_mismatch".into(),
                "fal requires a scoped credential".into(),
                RefusalDetail::new(RefusalClass::Permanent),
            )
        })?;
        let mut vendor_id = None;
        let mut done = false;
        let outcome = async {
            let reply = self
                .queue(
                    &request.url,
                    &generation.body,
                    Arc::new(credential),
                    request.vendor_job.as_ref(),
                    cancel,
                    &mut vendor_id,
                )
                .await?;
            let url = reply
                .pointer(generation.result_url)
                .and_then(Value::as_str)
                .ok_or_else(|| failure(Outcome::MalformedReply))?;
            // The generation is billed even if the separate download fails.
            done = true;
            let bytes = polled::answer(self.poll_interval, self.timeout, || {
                self.download(url, generation.mime, generation.cap)
            })
            .await?;
            let output = if generation.mime == "video/mp4" {
                video_output(&bytes)
            } else {
                decoded_image(generation.mime, &bytes)
                    .map(|image| JobOutput::Image(ImageOutput::new(vec![image])))
            };
            output.ok_or_else(|| failure(Outcome::MalformedReply))
        }
        .await;
        let measurements = done.then(|| vec![generation.measurement]);
        let mut report = EngineReport::new(
            outcome,
            measurements,
            vendor_id,
            request.decoded_duration_ms,
        );
        report.selectors = price_selectors(Family::Fal, &request.request.input, &request.terms);
        Ok(report)
    }
}
