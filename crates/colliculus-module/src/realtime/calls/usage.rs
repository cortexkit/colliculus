use colliculus_engines::engine::realtime::{InputTokenDetails, TokenDetails, TokenUsage};
use cortexkit_role_media::usage::{
    decimal_is_valid, Measure, Measurement, MeasurementRole as Role, Source, Unit,
};

const SCALE: u128 = 1_000_000_000;

fn count(value: &Option<String>) -> Option<u128> {
    let value = value.as_ref().filter(|value| decimal_is_valid(value))?;
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    Some(whole.parse::<u128>().ok()? * SCALE + format!("{fraction:0<9}").parse::<u128>().ok()?)
}

fn push(out: &mut Vec<Measurement>, role: Role, value: Option<u128>, measure: Measure) {
    if let Some(value) = value {
        let quantity = if value % SCALE == 0 {
            (value / SCALE).to_string()
        } else {
            format!("{}.{:09}", value / SCALE, value % SCALE)
                .trim_end_matches('0')
                .to_owned()
        };
        out.push(Measurement::new(
            role,
            Unit::Token,
            quantity,
            measure,
            Source::VendorReply,
        ));
    }
}

fn dropped_images(details: &TokenDetails) {
    if let Some(count) = count(&details.image_tokens).filter(|count| *count > 0) {
        tracing::warn!(image_tokens_nanos = %count, "unsupported voice image tokens dropped");
    }
}

pub(super) struct Response {
    pub measurements: Vec<Measurement>,
    pub input_details: bool,
}

fn cached_split(details: &InputTokenDetails) -> Option<(Option<u128>, Option<u128>)> {
    let text = count(&details.tokens.text_tokens);
    let audio = count(&details.tokens.audio_tokens);
    if let Some(cached) = &details.cached_tokens_details {
        let cached_text = count(&cached.text_tokens);
        let cached_audio = count(&cached.audio_tokens);
        if cached_text.unwrap_or(0) > text.unwrap_or(0)
            || cached_audio.unwrap_or(0) > audio.unwrap_or(0)
        {
            return None;
        }
        Some((cached_text, cached_audio))
    } else if let Some(cached) = count(&details.cached_tokens) {
        // A nonzero cache total cannot be priced across two nonzero input kinds.
        if cached == 0 {
            Some((text.map(|_| 0), audio.map(|_| 0)))
        } else if text.unwrap_or(0) == 0 && cached <= audio.unwrap_or(0) {
            Some((text.map(|_| 0), audio.map(|_| cached)))
        } else if audio.unwrap_or(0) == 0 && cached <= text.unwrap_or(0) {
            Some((text.map(|_| cached), audio.map(|_| 0)))
        } else {
            None
        }
    } else {
        Some((None, None))
    }
}

pub(super) fn response(usage: &TokenUsage) -> Response {
    let mut out = Vec::new();
    let mut input_details = false;
    if let Some(details) = &usage.input_token_details {
        let text = count(&details.tokens.text_tokens);
        let audio = count(&details.tokens.audio_tokens);
        if let Some(cached) = &details.cached_tokens_details {
            dropped_images(cached);
        }
        if let Some((cached_text, cached_audio)) = cached_split(details) {
            input_details = true;
            push(
                &mut out,
                Role::Input,
                text.map(|n| n - cached_text.unwrap_or(0)),
                Measure::Billed,
            );
            push(
                &mut out,
                Role::InputAudio,
                audio.map(|n| n - cached_audio.unwrap_or(0)),
                Measure::Billed,
            );
            push(&mut out, Role::CacheRead, cached_text, Measure::Billed);
            push(
                &mut out,
                Role::CachedInputAudio,
                cached_audio,
                Measure::Billed,
            );
        } else {
            tracing::warn!(
                unattributable_cache_reports = 1,
                "ambiguous or contradictory voice cache usage"
            );
        }
        dropped_images(&details.tokens);
    }
    if let Some(details) = &usage.output_token_details {
        push(
            &mut out,
            Role::Output,
            count(&details.text_tokens),
            Measure::Billed,
        );
        push(
            &mut out,
            Role::OutputAudio,
            count(&details.audio_tokens),
            Measure::Billed,
        );
        dropped_images(details);
    }
    Response {
        measurements: out,
        input_details,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(text: Option<&str>, audio: Option<&str>) -> InputTokenDetails {
        InputTokenDetails {
            tokens: TokenDetails {
                text_tokens: text.map(str::to_owned),
                audio_tokens: audio.map(str::to_owned),
                image_tokens: Some("8".into()),
            },
            ..Default::default()
        }
    }
    fn values(usage: TokenUsage) -> Vec<(Role, String, Measure)> {
        response(&usage)
            .measurements
            .into_iter()
            .map(|m| {
                assert_eq!(m.unit, Unit::Token);
                assert_eq!(m.source, Source::VendorReply);
                (m.role, m.quantity, m.measure)
            })
            .collect()
    }

    #[test]
    fn voice_roles_keep_exact_cached_splits_and_drop_images() {
        let mut details = input(Some("2"), Some("4"));
        details.cached_tokens_details = Some(TokenDetails {
            text_tokens: Some("2".into()),
            audio_tokens: Some("1".into()),
            image_tokens: Some("7".into()),
        });
        let actual = values(TokenUsage {
            input_token_details: Some(details),
            output_token_details: Some(TokenDetails {
                text_tokens: Some("0".into()),
                audio_tokens: Some("5".into()),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(
            actual,
            vec![
                (Role::Input, "0".into(), Measure::Billed),
                (Role::InputAudio, "3".into(), Measure::Billed),
                (Role::CacheRead, "2".into(), Measure::Billed),
                (Role::CachedInputAudio, "1".into(), Measure::Billed),
                (Role::Output, "0".into(), Measure::Billed),
                (Role::OutputAudio, "5".into(), Measure::Billed)
            ]
        );
    }

    #[test]
    fn voice_cached_totals_are_billed_only_when_the_split_is_forced() {
        for (text, audio, cached, expected) in [
            (
                Some("2"),
                Some("4"),
                "0",
                vec![
                    (Role::Input, "2"),
                    (Role::InputAudio, "4"),
                    (Role::CacheRead, "0"),
                    (Role::CachedInputAudio, "0"),
                ],
            ),
            (
                Some("0"),
                Some("4"),
                "3",
                vec![
                    (Role::Input, "0"),
                    (Role::InputAudio, "1"),
                    (Role::CacheRead, "0"),
                    (Role::CachedInputAudio, "3"),
                ],
            ),
            (
                None,
                Some("4"),
                "3",
                vec![(Role::InputAudio, "1"), (Role::CachedInputAudio, "3")],
            ),
            (
                Some("2"),
                Some("0"),
                "1",
                vec![
                    (Role::Input, "1"),
                    (Role::InputAudio, "0"),
                    (Role::CacheRead, "1"),
                    (Role::CachedInputAudio, "0"),
                ],
            ),
            (
                Some("2"),
                None,
                "1",
                vec![(Role::Input, "1"), (Role::CacheRead, "1")],
            ),
            (
                Some("0"),
                Some("0"),
                "0",
                vec![
                    (Role::Input, "0"),
                    (Role::InputAudio, "0"),
                    (Role::CacheRead, "0"),
                    (Role::CachedInputAudio, "0"),
                ],
            ),
            (None, None, "0", vec![]),
        ] {
            let mut details = input(text, audio);
            details.cached_tokens = Some(cached.into());
            let usage = TokenUsage {
                input_token_details: Some(details),
                ..Default::default()
            };
            assert!(response(&usage).input_details);
            let actual = values(usage);
            assert_eq!(
                actual
                    .iter()
                    .map(|(role, n, _)| (role.clone(), n.as_str()))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(actual
                .iter()
                .all(|(_, _, measure)| *measure == Measure::Billed));
        }
    }

    #[test]
    fn voice_nonzero_cached_totals_with_two_input_kinds_are_not_attributed() {
        for cached in ["1", "5", "6", "9"] {
            let mut details = input(Some("2"), Some("4"));
            details.cached_tokens = Some(cached.into());
            let usage = TokenUsage {
                input_token_details: Some(details),
                ..Default::default()
            };
            assert!(!response(&usage).input_details);
            assert!(values(usage).is_empty());
        }
    }

    #[test]
    fn voice_contradictory_cached_counts_degrade_input_instead_of_clamping() {
        for (text, audio, cached_text, cached_audio, total) in [
            (Some("2"), Some("4"), Some("3"), Some("1"), None),
            (Some("2"), Some("4"), Some("1"), Some("5"), None),
            (None, Some("4"), Some("1"), None, None),
            (Some("2"), None, None, Some("1"), None),
            (Some("0"), Some("4"), None, None, Some("5")),
            (Some("2"), Some("0"), None, None, Some("3")),
        ] {
            let mut details = input(text, audio);
            details.cached_tokens = total.map(str::to_owned);
            if cached_text.is_some() || cached_audio.is_some() {
                details.cached_tokens_details = Some(TokenDetails {
                    text_tokens: cached_text.map(str::to_owned),
                    audio_tokens: cached_audio.map(str::to_owned),
                    ..Default::default()
                });
            }
            let usage = TokenUsage {
                input_token_details: Some(details),
                output_token_details: Some(TokenDetails {
                    text_tokens: Some("1".into()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert!(!response(&usage).input_details);
            let actual = values(usage);
            assert_eq!(actual, vec![(Role::Output, "1".into(), Measure::Billed)]);
        }
    }

    #[test]
    fn missing_details_do_not_invent_billed_roles() {
        assert!(values(TokenUsage::default()).is_empty());
        assert_eq!(
            values(TokenUsage {
                input_tokens: Some("12".into()),
                output_tokens: Some("0".into()),
                totals_without_details: true,
                ..Default::default()
            }),
            vec![]
        );
        assert_eq!(
            values(TokenUsage {
                input_token_details: Some(input(None, Some("0"))),
                output_tokens: Some("4".into()),
                ..Default::default()
            }),
            vec![(Role::InputAudio, "0".into(), Measure::Billed)]
        );
    }
}
