use std::collections::BTreeMap;

use cortexkit_role_budget::MAX_NANOS;
use cortexkit_role_media::{describe::Engine, jobs::JobInput};
use serde::Serialize;

use crate::{
    budget::{job_estimate_with_selectors, job_price_selectors},
    catalog::CatalogEntry,
};

use super::store::Input;

pub(crate) const OUTPUT_PRICED_CEILING: u64 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("price_unknown")]
pub(crate) struct PriceUnknown;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PriceQuote {
    pub(crate) est_cost_nanos: u64,
    pub(crate) max_cost_nanos: u64,
    pub(crate) selectors: BTreeMap<String, String>,
    pub(crate) quantities: Vec<RateQuantity>,
}

/// A quantity per job, expressed as quantity / denominator in the rate's unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RateQuantity {
    pub(crate) key: String,
    pub(crate) quantity: u64,
    pub(crate) denominator: u64,
}

pub(super) fn quote_task(
    entry: Option<&CatalogEntry>,
    engine: &Engine,
    input: &Input,
    count: u64,
) -> Result<Option<PriceQuote>, PriceUnknown> {
    match input {
        Input::Job(input) => quote(entry, engine, input, None, count),
        Input::VideoFromImage(input) => quote(entry, engine, &input.facts(), None, count),
        Input::Transcription(input) => quote(
            entry,
            engine,
            &input.facts(),
            Some(input.duration_ms()),
            count,
        ),
    }
}

/// Quote validated, normalized input. `count` is the number of jobs:
/// one per image in a batch and one for any other kind.
/// Only a local engine can succeed without a quote.
pub(crate) fn quote(
    entry: Option<&CatalogEntry>,
    engine: &Engine,
    input: &JobInput,
    duration_ms: Option<u64>,
    count: u64,
) -> Result<Option<PriceQuote>, PriceUnknown> {
    if engine.local {
        return Ok(None);
    }
    let selectors = job_price_selectors(engine, input);
    let entry = entry
        .filter(|entry| !entry.decommissioned)
        .ok_or(PriceUnknown)?;
    let estimate = job_estimate_with_selectors(entry, engine, input, duration_ms, &selectors)
        .ok_or(PriceUnknown)?;
    let est_cost_nanos = estimate
        .cost_nanos()
        .checked_mul(count)
        .ok_or(PriceUnknown)?;
    let multiplier = if estimate.output_priced {
        OUTPUT_PRICED_CEILING
    } else {
        1
    };
    // Do not silently clamp: the approved maximum must cover the whole batch.
    let max_cost_nanos = est_cost_nanos
        .checked_mul(multiplier)
        .and_then(|cost| cost.checked_add(estimate.headroom_nanos.checked_mul(count)?))
        .filter(|cost| (1..=MAX_NANOS).contains(cost))
        .ok_or(PriceUnknown)?;
    Ok(Some(PriceQuote {
        est_cost_nanos,
        max_cost_nanos,
        selectors,
        quantities: estimate
            .rates()
            .map(|rate| RateQuantity {
                key: rate.key.to_owned(),
                quantity: rate.quantity,
                denominator: rate.denominator,
            })
            .collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::{engine_row, estimate_job_with_selectors};
    use colliculus_core::catalog::{Pricing, Rate};
    use cortexkit_role_media::{
        describe::Kind,
        jobs::{ImageInput, SubmitRequest, SynthesizeInput, VideoInput},
    };

    fn engine(kind: Kind, provider: &str, model: &str) -> &'static Engine {
        &engine_row(&kind, provider, model).unwrap().engine
    }

    fn entry(prices: &[(&str, u64)]) -> CatalogEntry {
        CatalogEntry {
            decommissioned: false,
            wire_api: None,
            price_states: BTreeMap::new(),
            pricing: Pricing {
                usd: prices
                    .iter()
                    .map(|(key, units)| {
                        (
                            (*key).into(),
                            Rate {
                                units: *units,
                                exponent: 9,
                                per: 1,
                            },
                        )
                    })
                    .collect(),
                ..Pricing::default()
            },
        }
    }

    fn speech(text: &str) -> JobInput {
        JobInput::Synthesize(SynthesizeInput::new(
            text.into(),
            "example-voice".into(),
            "audio/wav".into(),
        ))
    }

    /// The first real image cost more than was reserved for it, because the
    /// model's own text was left out of the estimate.
    #[test]
    fn a_google_image_reserves_enough_for_the_text_the_model_writes() {
        let mut prices = entry(&[
            ("rate.input", 1_500),
            ("rate.output", 7_500),
            ("rate.output_image", 30_000),
        ]);
        let engine = engine(Kind::Image, "google", "gemini-nano-banana-3");
        let mut image = ImageInput::new("example".into());
        image.size = Some("1:1".into());
        let input = JobInput::Image(image);
        let one = quote(Some(&prices), engine, &input, None, 1)
            .unwrap()
            .unwrap();
        let charged = 17 * 1_500 + 845 * 7_500 + 1_120 * 30_000;
        assert_eq!(one.est_cost_nanos, 1_120 * 30_000 + 1_000 * 7_500);
        assert!(one.est_cost_nanos >= charged);
        assert_eq!(one.max_cost_nanos, one.est_cost_nanos + 1_000 * 7_500);
        let two = quote(Some(&prices), engine, &input, None, 2)
            .unwrap()
            .unwrap();
        assert_eq!(two.max_cost_nanos, 2 * one.max_cost_nanos);

        // A catalog that doesn't price text still gives an image estimate.
        prices.pricing.usd.remove("rate.output");
        let quote = quote(Some(&prices), engine, &input, None, 1)
            .unwrap()
            .unwrap();
        assert_eq!(quote.est_cost_nanos, 1_120 * 30_000);
        assert_eq!(quote.max_cost_nanos, quote.est_cost_nanos);
    }

    fn compare_lane(
        engine: &Engine,
        input: JobInput,
        prices: &CatalogEntry,
        selectors: BTreeMap<String, String>,
        expected_nanos: u64,
        expected_max: u64,
    ) -> PriceQuote {
        let request = SubmitRequest::new(
            "example-job".into(),
            engine.kind.clone(),
            input,
            engine.model.clone(),
        );
        let tool = quote(Some(prices), engine, &request.input, None, 1)
            .unwrap()
            .unwrap();
        assert_eq!(tool.selectors, selectors);
        assert_eq!(
            estimate_job_with_selectors(prices, engine, &request, None, &selectors),
            Some(expected_nanos),
        );
        assert_eq!(tool.est_cost_nanos, expected_nanos);
        assert_eq!(tool.max_cost_nanos, expected_max);
        tool
    }

    #[test]
    fn non_ascii_speech_matches_lane_for_utf8_and_utf16() {
        let text = "é🦊";
        for (provider, model, key, quantity) in [
            ("fish-audio", "s3-pro", "rate.input.per_utf8_byte", 6),
            ("inworld", "inworld-tts-2", "rate.input.per_utf16_unit", 3),
        ] {
            let tool = compare_lane(
                engine(Kind::Synthesize, provider, model),
                speech(text),
                &entry(&[(key, 7)]),
                BTreeMap::new(),
                7 * quantity,
                7 * quantity,
            );
            assert_eq!(
                tool.quantities,
                [RateQuantity {
                    key: key.into(),
                    quantity,
                    denominator: 1
                }]
            );
        }
    }

    #[test]
    fn video_matches_lane_for_per_video_and_per_second_rates() {
        let input = JobInput::Video(
            VideoInput::new("example".into(), 5)
                .with_resolution("720p".into())
                .with_audio(false),
        );
        let per_video = "rate.output_video.per_video.resolution.720p";
        let wan = entry(&[
            (per_video, 31),
            ("rate.output_video.per_video.resolution.480p", 20),
        ]);
        let tool = compare_lane(
            engine(Kind::Video, "replicate", "wan-video/wan-2.2-t2v-fast"),
            input.clone(),
            &wan,
            [("resolution".into(), "720p".into())].into(),
            31,
            31,
        );
        assert_eq!(
            tool.quantities,
            [RateQuantity {
                key: per_video.into(),
                quantity: 1,
                denominator: 1
            }]
        );
        let per_second = "rate.output_video.per_second.audio.off";
        let kling = entry(&[
            (per_second, 31),
            ("rate.output_video.per_second.audio.on", 80),
        ]);
        let tool = compare_lane(
            engine(
                Kind::Video,
                "fal",
                "fal-ai/kling-video/v3/pro/text-to-video",
            ),
            input,
            &kling,
            [("audio".into(), "off".into())].into(),
            155,
            155,
        );
        assert_eq!(
            tool.quantities,
            [RateQuantity {
                key: per_second.into(),
                quantity: 5,
                denominator: 1
            }]
        );
    }

    #[test]
    fn output_priced_speech_reserves_twice_the_existing_estimate() {
        let rime = compare_lane(
            engine(Kind::Synthesize, "rime", "coda"),
            speech("Hello world"),
            &entry(&[("rate.output_audio.per_second", 11)]),
            BTreeMap::new(),
            22,
            44,
        );
        assert_eq!(
            rime.quantities,
            [RateQuantity {
                key: "rate.output_audio.per_second".into(),
                quantity: 2,
                denominator: 1
            }]
        );
        let gemini = compare_lane(
            engine(Kind::Synthesize, "google", "gemini-3.8-flash-tts"),
            speech(&"a".repeat(60)),
            &entry(&[("rate.input", 2), ("rate.output_audio", 5)]),
            BTreeMap::new(),
            530,
            1_060,
        );
        assert_eq!(
            gemini.quantities,
            [
                RateQuantity {
                    key: "rate.input".into(),
                    quantity: 60,
                    denominator: 4
                },
                RateQuantity {
                    key: "rate.output_audio".into(),
                    quantity: 1_500,
                    denominator: 15
                },
            ]
        );
    }

    #[test]
    fn missing_required_rates_and_zero_cost_refuse_instead_of_quoting_zero() {
        let gemini = engine(Kind::Synthesize, "google", "gemini-3.8-flash-tts");
        let text = speech("example speech");
        for prices in [
            None,
            Some(entry(&[])),
            Some(entry(&[("rate.input", 2)])),
            Some(entry(&[("rate.output_audio", 5)])),
            Some(entry(&[("rate.input", 0), ("rate.output_audio", 0)])),
        ] {
            let err = quote(prices.as_ref(), gemini, &text, None, 1).unwrap_err();
            assert_eq!(err.to_string(), "price_unknown");
        }
        let kling = engine(
            Kind::Video,
            "fal",
            "fal-ai/kling-video/v3/pro/text-to-video",
        );
        let silent_video = JobInput::Video(VideoInput::new("example".into(), 5).with_audio(false));
        let with_audio_only = entry(&[("rate.output_video.per_second.audio.on", 80)]);
        assert_eq!(
            quote(Some(&with_audio_only), kling, &silent_video, None, 1),
            Err(PriceUnknown),
        );
    }

    #[test]
    fn a_local_engine_skips_pricing_and_a_batch_holds_per_image_cost() {
        let engine = engine(Kind::Image, "openai", "gpt-image-2.6-flare");
        let mut local = engine.clone();
        local.local = true;
        let input =
            JobInput::Image(ImageInput::new("example".into()).with_size("1024x1024".into()));
        assert_eq!(quote(None, &local, &input, None, 3), Ok(None));
        let prices = entry(&[("rate.output_image.per_image", 7)]);
        let tool = quote(Some(&prices), engine, &input, None, 3)
            .unwrap()
            .unwrap();
        assert_eq!((tool.est_cost_nanos, tool.max_cost_nanos), (21, 21));
        let too_expensive = entry(&[("rate.output_image.per_image", MAX_NANOS)]);
        assert_eq!(
            quote(Some(&too_expensive), engine, &input, None, 3),
            Err(PriceUnknown)
        );
    }
}
