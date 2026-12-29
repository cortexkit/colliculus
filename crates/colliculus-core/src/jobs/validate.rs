use super::{
    sqlite::{field_error, member},
    EngineBinding,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    bias::check_bias,
    check_caller_id,
    describe::{language_matches, mime_matches, Engine, Kind},
    errors::{CheckError, Refusal},
    jobs::{check_input, JobInput, JobOutput, SubmitRequest},
    objects::{check_media, check_message_budget, MediaValue},
};

pub(super) fn checked(error: CheckError) -> Refusal {
    field_error(&error.code, error.field.as_deref().unwrap_or("params"))
}

pub(super) fn media(request: &SubmitRequest) -> Vec<(String, &MediaValue)> {
    match &request.input {
        JobInput::Transcribe(input) => vec![("input.audio".into(), &input.audio)],
        JobInput::Image(input) => references(input.references.as_deref()),
        JobInput::Video(input) => references(input.references.as_deref()),
        _ => vec![],
    }
}

pub(super) fn output_media(output: &JobOutput) -> Vec<&MediaValue> {
    match output {
        JobOutput::Synthesize(output) => vec![&output.audio],
        JobOutput::Image(output) => output.images.iter().collect(),
        JobOutput::Video(output) => vec![&output.video],
        JobOutput::Object(output) => vec![&output.output_object],
        _ => vec![],
    }
}

fn references(values: Option<&[MediaValue]>) -> Vec<(String, &MediaValue)> {
    values
        .unwrap_or_default()
        .iter()
        .enumerate()
        .map(|(index, value)| (format!("input.references[{index}]"), value))
        .collect()
}

pub(super) fn shape(request: &SubmitRequest) -> Result<(), Refusal> {
    check_caller_id(&request.client_job_id, "client_job_id").map_err(checked)?;
    check_input(&request.input).map_err(checked)?;
    if request
        .agent_id
        .as_deref()
        .is_some_and(|id| id.chars().count() > 256)
    {
        return Err(field_error("invalid_params", "agent_id"));
    }
    check_message_budget(
        &serde_json::to_value(request).map_err(|_| field_error("invalid_params", "params"))?,
    )
    .map_err(checked)?;
    for (field, value) in media(request) {
        check_media(value).map_err(|error| {
            let path = error
                .field
                .map_or(field.clone(), |suffix| format!("{field}.{suffix}"));
            field_error("invalid_params", &path)
        })?;
    }
    if let JobInput::Transcribe(input) = &request.input {
        if let Some(bias) = &input.bias {
            check_bias(bias).map_err(|_| field_error("invalid_params", "input.bias"))?;
        }
    }
    if matches!(&request.input, JobInput::Video(input) if input.duration_s == 0) {
        return Err(field_error("invalid_params", "input.duration_s"));
    }
    Ok(())
}

pub(super) fn matching(
    request: &SubmitRequest,
    engines: &[EngineBinding],
) -> Result<EngineBinding, Refusal> {
    if !matches!(
        request.kind,
        Kind::Transcribe | Kind::Synthesize | Kind::Image | Kind::Video
    ) {
        return Err(field_error("unsupported", "kind"));
    }
    let binding = engines
        .iter()
        .find(|binding| {
            binding.engine.kind == request.kind && binding.engine.model == request.model
        })
        .ok_or_else(|| field_error("unsupported", "model"))?;
    let engine = &binding.engine;
    let unsupported = |field| field_error("unsupported", field);
    match (&request.kind, &request.input) {
        (Kind::Transcribe, JobInput::Transcribe(input)) => {
            if !engine
                .formats
                .iter()
                .any(|mime| mime_matches(mime, &input.audio.mime))
            {
                return Err(unsupported("input.audio.mime"));
            }
            if input.language.as_ref().is_some_and(|language| {
                !engine
                    .languages
                    .as_ref()
                    .is_some_and(|list| list.iter().any(|fact| language_matches(fact, language)))
            }) {
                return Err(unsupported("input.language"));
            }
            if input.bias.is_some() && !engine.accepts_bias() {
                return Err(unsupported("input.bias"));
            }
        }
        (Kind::Synthesize, JobInput::Synthesize(input)) => {
            output_format(&engine.formats, Some(&input.format))?;
            list_fact(&engine.voices, Some(&input.voice), "input.voice")?;
        }
        (Kind::Image, JobInput::Image(input)) => {
            output_format(&engine.formats, input.format.as_deref())?;
            list_fact(&engine.sizes, input.size.as_deref(), "input.size")?;
            if !engine.matches_aspect_ratio(input.aspect_ratio.as_deref()) {
                return Err(unsupported("input.aspect_ratio"));
            }
            list_fact(
                &engine.resolutions,
                input.resolution.as_deref(),
                "input.resolution",
            )?;
            list_fact(&engine.qualities, input.quality.as_deref(), "input.quality")?;
        }
        (Kind::Video, JobInput::Video(input)) => {
            let count = input.references.as_deref().unwrap_or_default().len();
            if binding
                .video_reference_count
                .is_some_and(|required| count != required)
                || (count != 0 && engine.reference_formats.as_ref().is_none_or(Vec::is_empty))
            {
                return Err(field_error("invalid_params", "input.references"));
            }
            if binding.video_reference_count.is_some() && input.aspect_ratio.is_some() {
                return Err(field_error("invalid_params", "input.aspect_ratio"));
            }
            output_format(&engine.formats, input.format.as_deref())?;
            if !engine.matches_aspect_ratio(input.aspect_ratio.as_deref()) {
                return Err(unsupported("input.aspect_ratio"));
            }
            if !engine.matches_audio(input.audio) {
                return Err(unsupported("input.audio"));
            }
            list_fact(
                &engine.resolutions,
                input.resolution.as_deref(),
                "input.resolution",
            )?;
        }
        _ => return Err(field_error("invalid_params", "input")),
    }
    if request.kind != Kind::Transcribe {
        for (field, value) in media(request) {
            if !engine
                .reference_formats
                .as_ref()
                .is_some_and(|formats| formats.iter().any(|mime| mime_matches(mime, &value.mime)))
            {
                return Err(unsupported(&field));
            }
        }
    }
    Ok(binding.clone())
}

fn output_format(formats: &[String], value: Option<&str>) -> Result<(), Refusal> {
    if value.is_some_and(|value| !formats.iter().any(|format| mime_matches(format, value))) {
        return Err(field_error("unsupported", "input.format"));
    }
    Ok(())
}

fn list_fact(facts: &Option<Vec<String>>, value: Option<&str>, field: &str) -> Result<(), Refusal> {
    if value.is_some_and(|value| {
        !facts
            .as_ref()
            .is_some_and(|facts| facts.iter().any(|fact| fact == value))
    }) {
        return Err(field_error("unsupported", field));
    }
    Ok(())
}

pub(super) fn limits(request: &SubmitRequest, engine: &Engine) -> Result<(), Refusal> {
    let (bytes, field) = match &request.input {
        JobInput::Transcribe(input) => (u128::from(input.audio.bytes), "input.audio"),
        JobInput::Synthesize(input) => (input.text.len() as u128, "input.text"),
        _ => (
            media(request)
                .iter()
                .map(|(_, value)| u128::from(value.bytes))
                .sum(),
            "input.references",
        ),
    };
    if engine
        .max_input_bytes
        .is_some_and(|limit| bytes > u128::from(limit))
    {
        return Err(too_large(field, "max_input_bytes"));
    }
    let duration = match &request.input {
        JobInput::Transcribe(input) => input.audio.duration_ms.map(u128::from),
        JobInput::Video(input) => Some(u128::from(input.duration_s) * 1_000),
        _ => None,
    };
    if duration
        .zip(engine.max_duration_ms)
        .is_some_and(|(duration, limit)| duration > u128::from(limit))
    {
        return Err(too_large(
            if request.kind == Kind::Video {
                "input.duration_s"
            } else {
                "input.audio"
            },
            "max_duration_ms",
        ));
    }
    Ok(())
}

fn too_large(field: &str, limit: &str) -> Refusal {
    member(field_error("input_too_large", field), "limit", limit.into())
}

pub(super) fn inline(value: &MediaValue) -> Result<Vec<u8>, Refusal> {
    STANDARD
        .decode(value.data.as_deref().unwrap_or_default())
        .map_err(|_| field_error("invalid_params", "input.audio.data"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_media::{describe::LatencyClass, jobs::VideoInput};

    #[test]
    fn media_video_job_admission_requires_the_compiled_reference_count() {
        let mut engine = Engine::new(
            Kind::Video,
            "fal".into(),
            "fixture-video".into(),
            false,
            vec!["video/mp4".into()],
            LatencyClass::Batch,
        );
        engine.reference_formats = Some(vec!["image/png".into()]);
        let mut picture_model = EngineBinding::from(engine.clone());
        picture_model.video_reference_count = Some(1);
        engine.reference_formats = None;
        let text_model = EngineBinding::from(engine);
        let picture =
            MediaValue::new("image/png".into(), 1, "a".repeat(64)).with_object_id("example".into());
        let request = |count: Option<usize>, ratio: Option<String>| {
            let mut input = VideoInput::new("A fern".into(), 5);
            input.references = count.map(|count| vec![picture.clone(); count]);
            input.aspect_ratio = ratio;
            SubmitRequest::new(
                "fixture-job".into(),
                Kind::Video,
                JobInput::Video(input),
                "fixture-video".into(),
            )
        };
        let error = |binding: &EngineBinding, input: SubmitRequest, field: &str| {
            let refusal = matching(&input, std::slice::from_ref(binding)).unwrap_err();
            assert_eq!(refusal.code, "invalid_params");
            assert_eq!(refusal.detail.members["field"], field);
        };
        error(&picture_model, request(None, None), "input.references");
        error(&picture_model, request(Some(0), None), "input.references");
        error(&picture_model, request(Some(2), None), "input.references");
        error(&text_model, request(Some(1), None), "input.references");
        error(
            &picture_model,
            request(Some(1), Some("1:1".into())),
            "input.aspect_ratio",
        );
        assert!(matching(&request(Some(1), None), &[picture_model]).is_ok());
    }
}
