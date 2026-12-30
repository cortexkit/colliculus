use std::collections::BTreeMap;

use colliculus_core::catalog::Rate;
use colliculus_engines::rows::{EngineRow, Family};
use cortexkit_role_media::{
    bias::MediaPrivacy,
    describe::{Engine, Kind},
    jobs::{ImageInput, JobInput, SynthesizeInput, TranscribeInput, VideoInput},
    objects::MediaValue,
};
use cortexkit_role_routing::media_choices::{MediaChoicesAnswer, MediaEngineChoice};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::{budget::engine_row, catalog::CatalogEntry};

use super::{
    pricing::{quote, PriceQuote},
    start_image,
};

#[derive(Debug, Serialize)]
pub(crate) struct Model {
    provider: String,
    model: String,
    local: bool,
    /// Each entry is USD `units × 10^-exponent` per `per` of the named unit.
    prices: BTreeMap<String, Rate>,
    limits: Map<String, Value>,
    /// The clip lengths that a request can ask a video model for.
    #[serde(skip_serializing_if = "Option::is_none")]
    durations_s: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    voices: Option<Vec<String>>,
    /// The kinds of file that a transcription model reads.
    #[serde(skip_serializing_if = "Option::is_none")]
    formats: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_image: Option<start_image::Limits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    typical_output: Option<TypicalOutput>,
    #[serde(flatten)]
    quote: Option<PriceQuote>,
}

/// Project a checked routing answer into the tool listing. Routing determines
/// availability; the local catalog supplies the same prices used to estimate jobs.
///
/// `declared` gives the engine as this module declares it. Its provider is the one it is
/// priced and described under, which can differ from the account provider routing lists
/// it by. It returns `None` for an engine this module doesn't run: routing also lists
/// other modules' local engines, and a task on one of those could only fail.
pub(crate) fn list(
    choices: &MediaChoicesAnswer,
    kind: &Kind,
    privacy: MediaPrivacy,
    declared: impl Fn(&MediaEngineChoice) -> Option<Engine>,
    mut catalog_entry: impl FnMut(&str, &str) -> Option<CatalogEntry>,
) -> Vec<Model> {
    choices
        .engines
        .iter()
        .filter(|choice| choice.local || privacy != MediaPrivacy::LocalOnly)
        .filter_map(|choice| {
            let engine = declared(choice)?;
            // The rows built into this program describe only engines at providers, so a
            // local transcription model has none.
            let row = engine_row(kind, &engine.provider, &choice.model);
            let voices = row.and_then(|row| row.engine.voices.as_ref()).cloned();
            if *kind == Kind::Synthesize && voices.as_ref().is_none_or(Vec::is_empty) {
                return None;
            }
            let entry = if choice.local {
                None
            } else {
                catalog_entry(&engine.provider, &choice.model).filter(|entry| !entry.decommissioned)
            };
            let start_image =
                row.and_then(|row| start_image::Limits::for_engine(&row.engine, &choice.facts));
            if let Some(row) = row.filter(|_| start_image.is_some()) {
                if entry
                    .as_ref()
                    .is_none_or(|entry| row.rate_keys.iter().any(|key| !entry.is_priced(key)))
                {
                    return None;
                }
            }
            let typical_output = row.and_then(|row| TypicalOutput::new(row, &choice.facts));
            let quote = row
                .zip(entry.as_ref())
                .zip(typical_output.as_ref())
                .and_then(|((row, entry), typical)| {
                    let (input, duration_ms) = typical.pricing_input();
                    quote(Some(entry), &row.engine, &input, duration_ms, 1)
                        .ok()
                        .flatten()
                });
            Some(Model {
                provider: choice.provider.clone(),
                model: choice.model.clone(),
                local: choice.local,
                prices: entry.map_or_else(BTreeMap::new, unit_prices),
                limits: choice.facts.clone(),
                durations_s: row
                    .filter(|_| *kind == Kind::Video)
                    .map(|row| clip_seconds(&row.engine, &choice.facts)),
                voices: if *kind == Kind::Synthesize {
                    voices
                } else {
                    None
                },
                formats: (*kind == Kind::Transcribe).then_some(engine.formats),
                start_image,
                typical_output,
                quote,
            })
        })
        .collect()
}

fn unit_prices(entry: CatalogEntry) -> BTreeMap<String, Rate> {
    let mut prices = entry.pricing.usd;
    for (key, state) in entry.price_states {
        if state == "stated_zero" {
            prices.insert(
                key,
                Rate {
                    units: 0,
                    exponent: 0,
                    per: 1,
                },
            );
        }
    }
    prices
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum TypicalOutput {
    Image {
        count: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        size: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        aspect_ratio: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        resolution: Option<String>,
    },
    Video {
        duration_s: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        aspect_ratio: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        resolution: Option<String>,
        audio: bool,
    },
    Speech {
        ascii_characters: usize,
    },
    Transcription {
        duration_ms: u64,
    },
}

/// The clip lengths in seconds that this model makes here: those of its engine,
/// within the narrower limits that routing can name. The listing shows them, and
/// a request for any other length is refused.
pub(super) fn clip_seconds(engine: &Engine, routed: &Map<String, Value>) -> Vec<u64> {
    let made = match engine_row(&engine.kind, &engine.provider, &engine.model) {
        Some(row) => row.clip_seconds(),
        None => engine.max_duration_ms.map(|ms| (1..=ms / 1_000).collect()),
    };
    let limit = |name: &str| routed.get(name).and_then(Value::as_u64);
    let allowed = limit("limit.output_duration_min_ms").unwrap_or(0)
        ..=limit("limit.output_duration_ms").unwrap_or(u64::MAX);
    let mut lengths = made.unwrap_or_default();
    lengths.retain(|seconds| allowed.contains(&(seconds * 1_000)));
    lengths
}

/// Whether routing's narrower list of aspect ratios, if it names one, has this one.
pub(super) fn routes_ratio(routed: &Map<String, Value>, ratio: &str) -> bool {
    routed
        .get("capability.aspect_ratios")
        .and_then(Value::as_array)
        .is_none_or(|ratios| {
            let mut entries = ratios.iter().filter_map(Value::as_str);
            entries.any(|entry| same_ratio(entry, ratio))
        })
}

/// A provider's own list can name a shape by its size, such as "1280:720", where the
/// tool says "16:9".
fn same_ratio(one: &str, other: &str) -> bool {
    let sides = |ratio: &str| {
        let (width, height) = ratio.split_once(':')?;
        let sides = (width.parse::<u32>().ok()?, height.parse::<u32>().ok()?);
        (sides.0 > 0 && sides.1 > 0).then_some((u64::from(sides.0), u64::from(sides.1)))
    };
    one == other
        || sides(one)
            .zip(sides(other))
            .is_some_and(|((w, h), (x, y))| w * y == x * h)
}

/// The engine's own spelling of a ratio, whichever of the two a Fonso wrote.
pub(super) fn engine_ratio(engine: &Engine, ratio: String) -> String {
    let mut own = engine.aspect_ratios.iter().flatten();
    own.find(|own| same_ratio(own, &ratio))
        .cloned()
        .unwrap_or(ratio)
}

impl TypicalOutput {
    /// Every value named here must be one that the tool accepts for this model.
    fn new(row: &EngineRow, routed: &Map<String, Value>) -> Option<Self> {
        let engine = &row.engine;
        let first = |values: &Option<Vec<String>>| values.as_ref()?.first().cloned();
        let ratio = |preferred: &str| {
            let mut ratios = engine.aspect_ratios.iter().flatten();
            let usual = ratios.clone().find(|ratio| *ratio == preferred);
            usual
                .filter(|ratio| routes_ratio(routed, ratio))
                .or_else(|| ratios.find(|ratio| routes_ratio(routed, ratio)))
                .cloned()
        };
        Some(match engine.kind {
            Kind::Image => {
                let size = first(&engine.sizes);
                let (aspect_ratio, resolution) = if size.is_none() {
                    // The Flux adapter defaults to 1k, not its smallest tier.
                    let resolution = if row.family == Family::Fal {
                        Some("1k".into())
                    } else {
                        first(&engine.resolutions)
                    };
                    (Some(ratio("1:1")?), resolution)
                } else {
                    (None, None)
                };
                Self::Image {
                    count: 1,
                    size,
                    aspect_ratio,
                    resolution,
                }
            }
            Kind::Video => {
                let lengths = clip_seconds(engine, routed);
                let usual = lengths.iter().find(|seconds| **seconds >= 5);
                Self::Video {
                    duration_s: *usual.or(lengths.last())?,
                    aspect_ratio: if row.video_reference_count.is_some() {
                        None
                    } else {
                        Some(ratio(engine.aspect_ratios.as_ref()?.first()?)?)
                    },
                    // Gemini Omni defaults to 720p even though it also offers 360p.
                    resolution: if row.family == Family::GeminiInteractions {
                        Some("720p".into())
                    } else {
                        first(&engine.resolutions)
                    },
                    audio: false,
                }
            }
            Kind::Synthesize => {
                let routed = routed.get("limit.input_bytes").and_then(Value::as_u64);
                let longest = [engine.max_input_bytes, routed].into_iter().flatten().min();
                Self::Speech {
                    ascii_characters: longest.unwrap_or(1_000).min(1_000) as usize,
                }
            }
            Kind::Transcribe => Self::Transcription {
                duration_ms: engine.max_duration_ms.unwrap_or(60_000).min(60_000),
            },
            _ => return None,
        })
    }

    /// Only the estimate sees these inputs; no text or audio is sent to an engine.
    fn pricing_input(&self) -> (JobInput, Option<u64>) {
        match self {
            Self::Image {
                size,
                aspect_ratio,
                resolution,
                ..
            } => {
                let mut input = ImageInput::new(String::new());
                input.size.clone_from(size);
                input.aspect_ratio.clone_from(aspect_ratio);
                input.resolution.clone_from(resolution);
                (JobInput::Image(input), None)
            }
            Self::Video {
                duration_s,
                aspect_ratio,
                resolution,
                audio,
            } => {
                let mut input = VideoInput::new(String::new(), *duration_s).with_audio(*audio);
                input.aspect_ratio.clone_from(aspect_ratio);
                input.resolution.clone_from(resolution);
                (JobInput::Video(input), None)
            }
            Self::Speech { ascii_characters } => (
                JobInput::Synthesize(SynthesizeInput::new(
                    "a".repeat(*ascii_characters),
                    String::new(),
                    String::new(),
                )),
                None,
            ),
            Self::Transcription { duration_ms } => {
                // Measured duration is the only audio fact used in the estimate.
                let audio = MediaValue::new(String::new(), 0, String::new());
                (
                    JobInput::Transcribe(TranscribeInput::new(audio)),
                    Some(*duration_ms),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use colliculus_core::catalog::Pricing;
    use cortexkit_role_media::describe::LatencyClass;
    use cortexkit_role_routing::media_choices::MediaBilling;
    use serde_json::json;

    fn same(choice: &MediaEngineChoice) -> Option<Engine> {
        Some(Engine::new(
            Kind::Transcribe,
            choice.provider.clone(),
            choice.model.clone(),
            choice.local,
            vec!["audio/wav".into()],
            LatencyClass::Batch,
        ))
    }

    fn answer(kind: &Kind, provider: &str, model: &str) -> MediaChoicesAnswer {
        let mut choice = MediaEngineChoice::new(provider, model, false, MediaBilling::PerUse);
        choice.facts.insert("limit.input_bytes".into(), json!(2048));
        let mut answer =
            MediaChoicesAnswer::new("example-catalog", "example-consumer", kind.as_str());
        answer.engines.push(choice);
        answer
    }

    fn listed(kind: Kind, provider: &str, model: &str, key: &str) -> Value {
        let mut choices = answer(&kind, provider, model);
        choices.engines[0].prices.insert(key.into(), json!(0.99));
        let models = list(
            &choices,
            &kind,
            MediaPrivacy::RemoteAllowed,
            same,
            |p, m| {
                assert_eq!((p, m), (provider, model));
                Some(CatalogEntry {
                    decommissioned: false,
                    wire_api: None,
                    price_states: BTreeMap::new(),
                    pricing: Pricing {
                        usd: [(
                            key.into(),
                            Rate {
                                units: 7,
                                exponent: 9,
                                per: 1,
                            },
                        )]
                        .into(),
                        ..Pricing::default()
                    },
                })
            },
        );
        assert_eq!(models.len(), 1);
        let model_json = serde_json::to_value(&models[0]).unwrap();
        assert_eq!(model_json["provider"], provider);
        assert_eq!(model_json["model"], model);
        assert_eq!(model_json["local"], false);
        assert_eq!(model_json["limits"], json!({"limit.input_bytes":2048}));
        assert_eq!(
            model_json["prices"],
            json!({key:{"units":7,"exponent":9,"per":1}})
        );
        model_json
    }

    #[test]
    fn a_typical_video_is_never_shorter_than_the_model_allows() {
        let model = "wan-video/wan-2.2-t2v-fast";
        for (shortest, expected) in [(None, 5), (Some(3_000), 5), (Some(5_063), 6)] {
            let mut choices = answer(&Kind::Video, "replicate", model);
            if let Some(ms) = shortest {
                choices.engines[0]
                    .facts
                    .insert("limit.output_duration_min_ms".into(), json!(ms));
            }
            let models = list(
                &choices,
                &Kind::Video,
                MediaPrivacy::RemoteAllowed,
                same,
                |_, _| None,
            );
            let listed = serde_json::to_value(&models[0]).unwrap();
            assert_eq!(listed["typical_output"]["duration_s"], expected);
        }
    }

    #[tokio::test]
    async fn every_listed_example_is_accepted_and_every_listed_length_and_no_other() {
        use crate::service::media_tools::{inputs::normalize, MediaKind};
        use crate::service::sets::kling_catalog;
        use colliculus_core::catalog::CatalogValue;
        use colliculus_engines::rows::compiled_rows;

        let CatalogValue::Entry(kling) = kling_catalog::answer().await.value else {
            panic!("expected catalog price")
        };
        let mut examples = 0;
        for row in compiled_rows().unwrap() {
            let kind = match row.engine.kind {
                Kind::Image => MediaKind::Image,
                Kind::Video => MediaKind::Video,
                Kind::Synthesize => MediaKind::Speech,
                Kind::Transcribe => MediaKind::Transcription,
                _ => continue,
            };
            let mut choices = answer(&row.engine.kind, &row.engine.provider, &row.engine.model);
            if row.video_reference_count.is_some() {
                choices.engines[0].facts = kling_catalog::limits();
            }
            let facts = &choices.engines[0].facts;
            let models = list(
                &choices,
                &row.engine.kind,
                MediaPrivacy::RemoteAllowed,
                same,
                |_, model| (model == kling_catalog::MODEL).then(|| kling.clone()),
            );
            let model = serde_json::to_value(&models[0]).unwrap();
            let mut args = json!({"provider":model["provider"], "model":model["model"]});
            let example = model["typical_output"].as_object().unwrap();
            let fields = args.as_object_mut().unwrap();
            match kind {
                MediaKind::Image | MediaKind::Video => {
                    fields.insert("prompt".into(), json!("a fern"));
                    fields.extend(example.clone());
                    if row.video_reference_count.is_some() {
                        assert_eq!(
                            model["start_image"],
                            json!({
                                "formats":["image/png","image/jpeg","image/webp"], "max_bytes":10485760,
                                "min_width":300, "min_height":300, "min_ratio":0.4, "max_ratio":2.5,
                            })
                        );
                        assert!(!example.contains_key("aspect_ratio"));
                        assert_eq!(model["est_cost_nanos"], 560_000_000);
                        fields.insert("start_image".into(), json!("art_fixture_picture"));
                    }
                }
                MediaKind::Speech => {
                    let length = example["ascii_characters"].as_u64().unwrap() as usize;
                    fields.insert("text".into(), json!("a".repeat(length)));
                    fields.insert("voice".into(), model["voices"][0].clone());
                }
                MediaKind::Transcription => {
                    // Its input is an artifact, so only the length can be compared.
                    let length = example["duration_ms"].as_u64().unwrap();
                    assert!(row.engine.max_duration_ms.is_none_or(|max| length <= max));
                    examples += 1;
                    continue;
                }
            }
            let accepted = |args: &Value| normalize(kind, args.clone(), &row.engine, facts).is_ok();
            assert!(accepted(&args), "{args}");
            examples += 1;
            if kind == MediaKind::Video {
                let lengths = model["durations_s"].as_array().unwrap();
                for seconds in 0..=60 {
                    args["duration_s"] = json!(seconds);
                    assert_eq!(accepted(&args), lengths.contains(&json!(seconds)), "{args}");
                }
            }
        }
        assert!(examples > 20);
    }

    #[test]
    fn listing_prices_typical_images_at_default_size_or_resolution() {
        let image = listed(
            Kind::Image,
            "openai",
            "gpt-image-2.6-flare",
            "rate.output_image",
        );
        assert_eq!(
            image["typical_output"],
            json!({"count":1,"size":"1024x1024"})
        );
        assert_eq!(image["est_cost_nanos"], 11_648);
        assert_eq!(image["max_cost_nanos"], 11_648);
        assert_eq!(
            image["quantities"],
            json!([{"key":"rate.output_image","quantity":1664,"denominator":1}])
        );
        let flux = listed(
            Kind::Image,
            "fal",
            "blackforestlabs/flux-3/text-to-image",
            "rate.output_image.per_image.resolution.1k",
        );
        assert_eq!(
            flux["typical_output"],
            json!({"count":1,"aspect_ratio":"1:1","resolution":"1k"})
        );
        assert_eq!(flux["selectors"], json!({"resolution":"1k"}));
        assert_eq!(flux["est_cost_nanos"], 7);
        assert_eq!(flux["max_cost_nanos"], 7);
    }

    #[test]
    fn listing_prices_five_seconds_of_video_without_audio() {
        let kling = listed(
            Kind::Video,
            "fal",
            "fal-ai/kling-video/v3/pro/text-to-video",
            "rate.output_video.per_second.audio.off",
        );
        assert_eq!(
            kling["typical_output"],
            json!({"duration_s":5,"aspect_ratio":"16:9","audio":false})
        );
        assert_eq!(kling["selectors"], json!({"audio":"off"}));
        assert_eq!(kling["est_cost_nanos"], 35);
        assert_eq!(kling["max_cost_nanos"], 35);
        let wan = listed(
            Kind::Video,
            "replicate",
            "wan-video/wan-2.2-t2v-fast",
            "rate.output_video.per_video.resolution.480p",
        );
        assert_eq!(wan["typical_output"]["resolution"], "480p");
        assert_eq!(wan["est_cost_nanos"], 7);
        assert_eq!(wan["max_cost_nanos"], 7);
    }

    #[test]
    fn listing_prices_a_thousand_ascii_characters_of_speech_and_shows_voices() {
        let rime = listed(
            Kind::Synthesize,
            "rime",
            "coda",
            "rate.output_audio.per_second",
        );
        assert_eq!(rime["typical_output"], json!({"ascii_characters":1000}));
        assert_eq!(rime["voices"], json!(["astra"]));
        assert_eq!(rime["est_cost_nanos"], 700);
        assert_eq!(rime["max_cost_nanos"], 1_400);
    }

    #[test]
    fn listing_prices_a_minute_of_transcription_without_bias_terms() {
        let assembly = listed(
            Kind::Transcribe,
            "assemblyai",
            "assemblyai-stt-3-7",
            "rate.input_audio.per_second.keyterms.off",
        );
        assert_eq!(assembly["typical_output"], json!({"duration_ms":60000}));
        assert_eq!(assembly["selectors"], json!({"keyterms":"off"}));
        assert_eq!(assembly["est_cost_nanos"], 420);
        assert_eq!(assembly["max_cost_nanos"], 420);
        assert!(assembly["formats"]
            .as_array()
            .unwrap()
            .contains(&json!("audio/wav")));
        assert!(assembly.get("voices").is_none());
    }

    #[test]
    fn the_guide_names_every_model_that_reads_video_files() {
        let guide = include_str!("guide.md");
        let named = guide
            .split_once("Only ")
            .and_then(|(_, rest)| rest.split_once("also read a video file"))
            .unwrap()
            .0
            .replace('\n', " ");
        for row in colliculus_engines::rows::compiled_rows().unwrap() {
            let engine = &row.engine;
            if engine.kind != Kind::Transcribe {
                continue;
            }
            let video: Vec<_> = engine
                .formats
                .iter()
                .filter(|format| format.starts_with("video/"))
                .collect();
            let name = format!("`{}` `{}`", engine.provider, engine.model);
            assert_eq!(named.contains(&name), !video.is_empty(), "{name}");
            assert!(video.iter().all(|format| *format == "video/mp4"), "{name}");
        }
    }

    #[test]
    fn local_only_hides_remote_engines_and_does_not_read_or_show_prices() {
        let kind = Kind::Image;
        let mut choices = answer(&kind, "openai", "gpt-image-2.6-flare");
        choices.engines.insert(
            0,
            MediaEngineChoice::new("example-local", "speaker", true, MediaBilling::Free),
        );
        let local = list(&choices, &kind, MediaPrivacy::LocalOnly, same, |_, _| {
            panic!("no price read")
        });
        let local = serde_json::to_value(local).unwrap();
        assert_eq!(
            local,
            json!([{"provider":"example-local","model":"speaker","local":true,
            "prices":{},"limits":{}}])
        );

        let allowed = list(
            &choices,
            &kind,
            MediaPrivacy::RemoteAllowed,
            same,
            |_, _| None,
        );
        let allowed = serde_json::to_value(allowed).unwrap();
        assert_eq!(allowed.as_array().unwrap().len(), 2);
        assert_eq!(allowed[1]["provider"], "openai");
        assert_eq!(allowed[1]["prices"], json!({}));
        assert!(allowed[1].get("est_cost_nanos").is_none());
        assert!(allowed[1].get("max_cost_nanos").is_none());
    }

    #[test]
    fn a_local_transcription_model_is_listed_free_with_the_files_it_reads() {
        let kind = Kind::Transcribe;
        let mut choices = answer(&kind, "openai", "gpt-transcribe");
        choices.engines = vec![MediaEngineChoice::new(
            "local",
            "qwen3-asr-1.7b",
            true,
            MediaBilling::Free,
        )];
        let listed = list(&choices, &kind, MediaPrivacy::LocalOnly, same, |_, _| {
            panic!("no price read")
        });
        assert_eq!(
            serde_json::to_value(listed).unwrap(),
            json!([{"provider":"local","model":"qwen3-asr-1.7b","local":true,
                "prices":{},"limits":{},"formats":["audio/wav"]}])
        );
    }

    #[test]
    fn speech_engines_without_a_declared_voice_are_not_listed_or_priced() {
        let kind = Kind::Synthesize;
        let choices = answer(&kind, "fixture", "speaker");
        assert!(list(
            &choices,
            &kind,
            MediaPrivacy::RemoteAllowed,
            same,
            |_, _| panic!("no price read")
        )
        .is_empty());
    }
}
