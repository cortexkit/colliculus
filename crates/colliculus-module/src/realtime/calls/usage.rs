use colliculus_engines::engine::realtime::{TokenDetails, TokenUsage};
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

pub(super) fn response(usage: &TokenUsage) -> Vec<Measurement> {
    let mut out = Vec::new();
    if let Some(details) = &usage.input_token_details {
        let text = count(&details.tokens.text_tokens);
        let audio = count(&details.tokens.audio_tokens);
        let (cached_text, cached_audio) = if let Some(cached) = &details.cached_tokens_details {
            dropped_images(cached);
            (
                count(&cached.text_tokens).map(|n| n.min(text.unwrap_or(0))),
                count(&cached.audio_tokens).map(|n| n.min(audio.unwrap_or(0))),
            )
        } else if let Some(cached) = count(&details.cached_tokens) {
            let text_cache = cached.min(text.unwrap_or(0));
            (
                text.map(|_| text_cache),
                audio.map(|n| cached.saturating_sub(text_cache).min(n)),
            )
        } else {
            (None, None)
        };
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
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use colliculus_engines::engine::realtime::InputTokenDetails;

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
            .into_iter()
            .map(|m| {
                assert_eq!(m.unit, Unit::Token);
                assert_eq!(m.source, Source::VendorReply);
                (m.role, m.quantity, m.measure)
            })
            .collect()
    }

    #[test]
    fn voice_roles_clamp_each_cache_kind_and_drop_images() {
        let mut details = input(Some("2"), Some("4"));
        details.cached_tokens_details = Some(TokenDetails {
            text_tokens: Some("3".into()),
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
    fn voice_cached_total_fills_text_then_audio_and_drops_excess() {
        for (cached, expected) in [
            ("1", ["1", "4", "1", "0"]),
            ("5", ["0", "1", "2", "3"]),
            ("9", ["0", "0", "2", "4"]),
        ] {
            let mut details = input(Some("2"), Some("4"));
            details.cached_tokens = Some(cached.into());
            let actual = values(TokenUsage {
                input_token_details: Some(details),
                ..Default::default()
            });
            assert_eq!(
                actual
                    .iter()
                    .map(|(_, n, _)| n.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(actual
                .iter()
                .all(|(_, _, measure)| *measure == Measure::Billed));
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
