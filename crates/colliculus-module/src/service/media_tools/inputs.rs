use cortexkit_role_budget::OutputFacts;
use cortexkit_role_media::{
    describe::Engine,
    jobs::{check_input, ImageInput, JobInput, SynthesizeInput, VideoInput},
};
use serde::Deserialize;
use serde_json::{Map, Value};
use subc_protocol::ErrorBody;

use super::{codes::Code, models, start_image, MediaKind};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImageArgs {
    #[serde(rename = "provider")]
    _provider: String,
    #[serde(rename = "model")]
    _model: String,
    prompt: String,
    size: Option<String>,
    aspect_ratio: Option<String>,
    resolution: Option<String>,
    format: Option<String>,
    #[serde(default = "one")]
    count: u64,
}

fn one() -> u64 {
    1
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VideoArgs {
    #[serde(rename = "provider")]
    _provider: String,
    #[serde(rename = "model")]
    _model: String,
    prompt: String,
    duration_s: u64,
    aspect_ratio: Option<String>,
    start_image: Option<String>,
    resolution: Option<String>,
    #[serde(default)]
    audio: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpeechArgs {
    #[serde(rename = "provider")]
    _provider: String,
    #[serde(rename = "model")]
    _model: String,
    text: String,
    voice: Option<String>,
    format: Option<String>,
}

pub(super) fn pin(args: &Value) -> Result<(&str, &str), ErrorBody> {
    let field = |key| {
        args.get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Code::field(key))
    };
    Ok((field("provider")?, field("model")?))
}

fn read<T: for<'de> Deserialize<'de>>(args: Value) -> Result<T, ErrorBody> {
    serde_path_to_error::deserialize(args).map_err(|error| {
        let path = error.path().to_string();
        // The decoder includes values in some errors. Recover only known field names.
        let missing = || {
            let message = error.inner().to_string();
            let name = message.strip_prefix("missing field `")?.split('`').next()?;
            ["prompt", "text", "duration_s", "aspect_ratio"]
                .contains(&name)
                .then_some(name.to_owned())
        };
        let field = if [
            "provider",
            "model",
            "prompt",
            "text",
            "size",
            "aspect_ratio",
            "start_image",
            "resolution",
            "format",
            "count",
            "duration_s",
            "audio",
            "voice",
            "title",
        ]
        .contains(&path.as_str())
        {
            path
        } else {
            missing().unwrap_or_else(|| "arguments".to_owned())
        };
        Code::field(&field)
    })
}

pub(super) struct Normalized {
    pub input: JobInput,
    pub start_image: Option<(String, start_image::Limits)>,
    pub count: u64,
    pub output: String,
    pub output_facts: OutputFacts,
}

pub(super) fn normalize(
    kind: MediaKind,
    args: Value,
    engine: &Engine,
    routed_facts: &Map<String, Value>,
) -> Result<Normalized, ErrorBody> {
    // A model often sends `null` for an argument that it leaves out.
    let given = |field| args.get(field).is_some_and(|value| !value.is_null());
    let start_image = if kind == MediaKind::Video {
        start_image::Limits::for_engine(engine, routed_facts)
    } else {
        None
    };
    if let Some(limits) = &start_image {
        if given("aspect_ratio") {
            return Err(ErrorBody::new(
                Code::InvalidParams.as_str(),
                "Do not set aspect_ratio: this video takes its shape from the picture.",
            )
            .with_detail(serde_json::json!({"field":"aspect_ratio", "retryable":false})));
        }
        if args
            .get("start_image")
            .and_then(Value::as_str)
            .is_none_or(|id| id.trim().is_empty())
        {
            return Err(limits.required());
        }
    } else if given("start_image") {
        return Err(Code::field("start_image"));
    }
    // Routing can advertise a narrower catalog limit than the compiled adapter supports.
    if let Some(ratio) = args.get("aspect_ratio").and_then(Value::as_str) {
        if !models::routes_ratio(routed_facts, ratio) {
            return Err(Code::field("aspect_ratio"));
        }
    }
    if kind == MediaKind::Speech {
        if let Some((text, max)) = args.get("text").and_then(Value::as_str).zip(
            routed_facts
                .get("limit.input_bytes")
                .and_then(Value::as_u64),
        ) {
            if text.len() as u64 > max {
                return Err(Code::field("text"));
            }
        }
    }
    let order = match kind {
        MediaKind::Image => image(read(args)?, engine)?,
        MediaKind::Video => video(read(args)?, engine, routed_facts, start_image)?,
        MediaKind::Speech => speech(read(args)?, engine)?,
        MediaKind::Transcription => return Err(Code::RouteUnavailable.into()),
    };
    check_input(&order.input).map_err(|error| {
        Code::field(
            error
                .field
                .as_deref()
                .unwrap_or("arguments")
                .trim_start_matches("input."),
        )
    })?;
    Ok(order)
}

fn image(args: ImageArgs, engine: &Engine) -> Result<Normalized, ErrorBody> {
    let ImageArgs {
        prompt,
        mut size,
        mut aspect_ratio,
        resolution,
        format,
        count,
        ..
    } = args;
    nonblank(&prompt, "prompt")?;
    if !(1..=4).contains(&count) {
        return Err(Code::field("count"));
    }
    if size.is_some() == aspect_ratio.is_some() {
        return Err(Code::field("size"));
    }
    if size.is_some() && resolution.is_some() {
        return Err(Code::field("resolution"));
    }
    if let Some(ratio) = &aspect_ratio {
        if check_input(&JobInput::Image(
            ImageInput::new(String::new()).with_aspect_ratio(ratio.clone()),
        ))
        .is_err()
        {
            return Err(Code::field("aspect_ratio"));
        }
        if let Some(sizes) = engine.sizes.as_deref().filter(|sizes| !sizes.is_empty()) {
            if resolution.is_some() {
                return Err(Code::field("resolution"));
            }
            size = Some(
                aspect_size(ratio, sizes)
                    .ok_or_else(|| Code::field("aspect_ratio"))?
                    .into(),
            );
            aspect_ratio = None;
        }
    }
    member(&engine.sizes, size.as_deref(), "size")?;
    member(
        &engine.aspect_ratios,
        aspect_ratio.as_deref(),
        "aspect_ratio",
    )?;
    member(&engine.resolutions, resolution.as_deref(), "resolution")?;
    let mut input = ImageInput::new(prompt);
    input.size = size;
    input.aspect_ratio = aspect_ratio;
    input.resolution = resolution;
    input.format = format.map(|format| match format.as_str() {
        "png" => "image/png".into(),
        "jpeg" => "image/jpeg".into(),
        "webp" => "image/webp".into(),
        _ => format,
    });
    output_format(engine, input.format.as_deref())?;
    let mut output_facts = OutputFacts::default();
    output_facts.count = Some(count);
    let mut output = format!("{count} image{}", if count == 1 { "" } else { "s" });
    let size = input.size.as_deref().and_then(dimensions);
    if let Some((width, height)) = size {
        output.push_str(&format!(", {width}x{height}"));
    }
    set_dimensions(
        &mut output_facts,
        size.or_else(|| input.resolution.as_deref().and_then(dimensions)),
    );
    if let Some(format) = input
        .format
        .as_ref()
        .filter(|format| engine.formats.contains(format))
    {
        output.push_str(&format!(", {format}"));
    }
    output_facts.format = known_format(input.format.as_deref(), engine);
    Ok(Normalized {
        input: JobInput::Image(input),
        start_image: None,
        count,
        output,
        output_facts,
    })
}

fn dimensions(text: &str) -> Option<(u32, u32)> {
    let (width, height) = text.split_once(['x', ':'])?;
    let (width, height) = (width.parse().ok()?, height.parse().ok()?);
    (width > 0 && height > 0).then_some((width, height))
}

fn set_dimensions(facts: &mut OutputFacts, size: Option<(u32, u32)>) {
    if let Some((width, height)) = size {
        facts.width = Some(u64::from(width));
        facts.height = Some(u64::from(height));
    }
}

fn known_format(requested: Option<&str>, engine: &Engine) -> Option<String> {
    let format = match (requested, engine.formats.as_slice()) {
        (Some(format), _) => format,
        (None, [only]) => only,
        (None, _) => return None,
    };
    // Engine inputs may accept names or MIME parameters, but cards take bare MIME types.
    let mime_part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$&^_.+-".contains(&byte))
    };
    (format.len() <= 100
        && format
            .split_once('/')
            .is_some_and(|(a, b)| mime_part(a) && mime_part(b)))
    .then(|| format.to_owned())
}

fn aspect_size<'a>(ratio: &str, sizes: &'a [String]) -> Option<&'a str> {
    let (w, h) = dimensions(ratio)?;
    let target = f64::from(w) / f64::from(h);
    sizes
        .iter()
        .filter_map(|size| {
            let (width, height) = dimensions(size)?;
            (width.cmp(&height) == w.cmp(&h)).then(|| {
                (
                    size.as_str(),
                    (f64::from(width) / f64::from(height) / target).ln().abs(),
                )
            })
        })
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(size, _)| size)
}

fn video(
    args: VideoArgs,
    engine: &Engine,
    routed_facts: &Map<String, Value>,
    limits: Option<start_image::Limits>,
) -> Result<Normalized, ErrorBody> {
    let VideoArgs {
        prompt,
        duration_s,
        mut aspect_ratio,
        start_image,
        resolution,
        audio,
        ..
    } = args;
    nonblank(&prompt, "prompt")?;
    if !models::clip_seconds(engine, routed_facts).contains(&duration_s) {
        return Err(Code::field("duration_s"));
    }
    let start_image = match limits {
        Some(limits) => Some((start_image.ok_or_else(|| limits.required())?, limits)),
        None => {
            let ratio = aspect_ratio.ok_or_else(|| Code::field("aspect_ratio"))?;
            let ratio = models::engine_ratio(engine, ratio);
            member(&engine.aspect_ratios, Some(&ratio), "aspect_ratio")?;
            aspect_ratio = Some(ratio);
            None
        }
    };
    member(&engine.resolutions, resolution.as_deref(), "resolution")?;
    if audio && engine.audio == Some(false) {
        return Err(Code::field("audio"));
    }
    let mut input = VideoInput::new(prompt, duration_s).with_audio(audio);
    input.aspect_ratio = aspect_ratio;
    input.resolution = resolution;
    let mut output_facts = OutputFacts::default();
    output_facts.count = Some(1);
    output_facts.duration_ms = Some(duration_s * 1_000);
    set_dimensions(
        &mut output_facts,
        input.resolution.as_deref().and_then(dimensions),
    );
    output_facts.format = known_format(input.format.as_deref(), engine);
    Ok(Normalized {
        input: JobInput::Video(input),
        output: if start_image.is_some() {
            format!("1 video, {duration_s} s, from a picture")
        } else {
            format!("1 video, {duration_s} s")
        },
        start_image,
        count: 1,
        output_facts,
    })
}

fn speech(args: SpeechArgs, engine: &Engine) -> Result<Normalized, ErrorBody> {
    let SpeechArgs {
        text,
        voice,
        format,
        ..
    } = args;
    nonblank(&text, "text")?;
    if engine
        .max_input_bytes
        .is_some_and(|max| text.len() as u64 > max)
    {
        return Err(Code::field("text"));
    }
    let voices = engine
        .voices
        .as_ref()
        .filter(|voices| !voices.is_empty())
        .ok_or(Code::EngineUnavailable)?;
    let voice = voice
        .filter(|voice| voices.contains(voice))
        .ok_or_else(|| Code::field("voice"))?;
    output_format(engine, format.as_deref())?;
    let format = format
        .or_else(|| engine.formats.first().cloned())
        .unwrap_or_default();
    let characters = text.chars().count();
    let mut output_facts = OutputFacts::default();
    output_facts.count = Some(1);
    output_facts.characters = Some(characters as u64);
    output_facts.format = known_format(Some(&format), engine);
    Ok(Normalized {
        input: JobInput::Synthesize(SynthesizeInput::new(text, voice, format)),
        start_image: None,
        count: 1,
        output: format!("1 speech clip, {characters} characters"),
        output_facts,
    })
}

fn nonblank(text: &str, field: &str) -> Result<(), ErrorBody> {
    text.chars()
        .any(|c| !c.is_whitespace() && !c.is_control())
        .then_some(())
        .ok_or_else(|| Code::field(field))
}

fn member(facts: &Option<Vec<String>>, value: Option<&str>, field: &str) -> Result<(), ErrorBody> {
    if let Some(value) = value {
        nonblank(value, field)?;
        if facts
            .as_ref()
            .is_none_or(|facts| !facts.iter().any(|fact| fact == value))
        {
            return Err(Code::field(field));
        }
    }
    Ok(())
}

fn output_format(engine: &Engine, format: Option<&str>) -> Result<(), ErrorBody> {
    if let Some(format) = format {
        nonblank(format, "format")?;
        if !engine.formats.is_empty()
            && !engine
                .formats
                .iter()
                .any(|fact| fact.eq_ignore_ascii_case(format))
        {
            return Err(Code::field("format"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_media::describe::LatencyClass;
    use serde_json::json;

    fn engine(kind: MediaKind, formats: &[&str]) -> Engine {
        Engine::new(
            kind.kind(),
            "fixture-provider".into(),
            "fixture-model".into(),
            false,
            formats.iter().map(|format| (*format).into()).collect(),
            LatencyClass::Interactive,
        )
    }

    #[test]
    fn named_sizes_do_not_supply_pixel_dimensions() {
        let mut image = engine(MediaKind::Image, &["image/png", "image/webp"]);
        image.sizes = Some(vec!["portrait".into()]);
        let mut video = engine(MediaKind::Video, &["video/mp4"]);
        video.aspect_ratios = Some(vec!["16:9".into()]);
        video.resolutions = Some(vec!["720p".into()]);
        video.max_duration_ms = Some(8_000);

        let image = normalize(
            MediaKind::Image,
            json!({"provider":"fixture-provider", "model":"fixture-model",
            "prompt":"Bird", "size":"portrait"}),
            &image,
            &Map::new(),
        )
        .unwrap();
        assert_eq!(image.output, "1 image");
        assert_eq!(
            serde_json::to_value(image.output_facts).unwrap(),
            json!({"count":1})
        );

        let video = normalize(
            MediaKind::Video,
            json!({"provider":"fixture-provider", "model":"fixture-model",
            "prompt":"Bird", "aspect_ratio":"16:9", "duration_s":5, "resolution":"720p"}),
            &video,
            &Map::new(),
        )
        .unwrap();
        assert_eq!(video.output, "1 video, 5 s");
        assert_eq!(
            serde_json::to_value(video.output_facts).unwrap(),
            json!({"count":1,"duration_ms":5000,"format":"video/mp4"})
        );
    }

    #[test]
    fn speech_requires_an_engine_with_voices_and_an_exact_listed_voice() {
        let mut synth = engine(MediaKind::Speech, &["audio/wav"]);
        let mut args =
            json!({"provider":"fixture-provider", "model":"fixture-model", "text":"Speak"});
        assert_eq!(
            normalize(MediaKind::Speech, args.clone(), &synth, &Map::new())
                .err()
                .unwrap()
                .code,
            "engine_unavailable"
        );
        synth.voices = Some(vec!["listed".into()]);
        assert_eq!(
            normalize(MediaKind::Speech, args.clone(), &synth, &Map::new())
                .err()
                .unwrap()
                .detail
                .unwrap()["field"],
            "voice"
        );
        args["voice"] = json!("unlisted");
        let error = normalize(MediaKind::Speech, args, &synth, &Map::new())
            .err()
            .unwrap();
        assert_eq!(error.detail.unwrap()["field"], "voice");
    }

    #[test]
    fn video_rejects_routed_limits_before_pricing_and_defaults_to_no_audio() {
        let mut video = engine(MediaKind::Video, &["video/mp4"]);
        video.max_duration_ms = Some(6_000);
        video.aspect_ratios = Some(vec!["16:9".into()]);
        let args = json!({"provider":"fixture-provider", "model":"fixture-model", "prompt":"Bird", "aspect_ratio":"16:9", "duration_s":5});
        let facts = [("limit.output_duration_ms".into(), json!(4_000))]
            .into_iter()
            .collect();
        let error = normalize(MediaKind::Video, args.clone(), &video, &facts)
            .err()
            .unwrap();
        assert_eq!(error.detail.unwrap()["field"], "duration_s");
        let normalized = normalize(MediaKind::Video, args, &video, &Map::new())
            .ok()
            .unwrap();
        let JobInput::Video(input) = normalized.input else {
            panic!("expected video input");
        };
        assert_eq!(input.audio, Some(false));
    }

    #[test]
    fn a_ratio_that_the_provider_names_by_its_size_is_taken_in_both_spellings() {
        let row = crate::budget::engine_row(&MediaKind::Video.kind(), "runway", "gen4.5").unwrap();
        // What the Model Catalog says about this model.
        let facts = [(
            "capability.aspect_ratios".into(),
            json!(["1280:720", "720:1280"]),
        )]
        .into_iter()
        .collect();
        let ordered = |ratio: &str| {
            let args = json!({"provider":"runway", "model":"gen4.5", "prompt":"Bird",
                "aspect_ratio":ratio, "duration_s":5});
            match normalize(MediaKind::Video, args, &row.engine, &facts) {
                Ok(order) => match order.input {
                    JobInput::Video(video) => video.aspect_ratio,
                    _ => panic!("expected a video"),
                },
                Err(error) => {
                    assert_eq!(error.detail.unwrap()["field"], "aspect_ratio");
                    None
                }
            }
        };
        for (written, sent) in [
            ("16:9", Some("16:9")),
            ("1280:720", Some("16:9")),
            ("9:16", Some("9:16")),
            ("1:1", None),
            ("0:0", None),
            ("wide", None),
        ] {
            assert_eq!(ordered(written).as_deref(), sent, "{written}");
        }
    }

    #[test]
    fn a_length_the_model_does_not_make_is_refused_for_its_field() {
        let refused = |provider: &str, model: &str, facts: Value, duration: u64| {
            let engine = &crate::budget::engine_row(&MediaKind::Video.kind(), provider, model)
                .unwrap()
                .engine;
            let args = json!({"provider":provider,"model":model,"prompt":"Bird",
                "aspect_ratio":"16:9","duration_s":duration});
            normalize(MediaKind::Video, args, engine, facts.as_object().unwrap())
                .err()
                .map(|error| error.detail.unwrap()["field"].clone())
        };
        let field = Some(json!("duration_s"));
        for duration in [5, 7, 9, 11, u64::MAX] {
            assert_eq!(refused("ltx", "ltx-2-5-pro", json!({}), duration), field);
        }
        for duration in [6, 8, 10] {
            assert_eq!(refused("ltx", "ltx-2-5-pro", json!({}), duration), None);
        }
        assert_eq!(refused("runway", "gen4.5", json!({}), 1), field);
        assert_eq!(refused("runway", "gen4.5", json!({}), 2), None);
        let shortest = json!({"limit.output_duration_min_ms":4_000});
        assert_eq!(refused("runway", "gen4.5", shortest.clone(), 3), field);
        assert_eq!(refused("runway", "gen4.5", shortest, 4), None);
    }

    #[test]
    fn undeclared_shape_and_duration_are_refused_with_the_input_field() {
        for (kind, fields, field) in [
            (MediaKind::Image, json!({"size":"512x512"}), "size"),
            (
                MediaKind::Image,
                json!({"aspect_ratio":"1:1"}),
                "aspect_ratio",
            ),
            (
                MediaKind::Video,
                json!({"aspect_ratio":"1:1","duration_s":5}),
                "duration_s",
            ),
        ] {
            let mut args =
                json!({"provider":"fixture-provider","model":"fixture-model","prompt":"Bird"});
            args.as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            let error = normalize(kind, args, &engine(kind, &[]), &Map::new())
                .err()
                .unwrap();
            assert_eq!(error.detail.unwrap()["field"], field);
        }
    }
}
