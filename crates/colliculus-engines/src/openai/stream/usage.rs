use cortexkit_role_media::usage::{
    decimal_is_valid, Measure, Measurement, MeasurementRole as Role, Source, Unit,
};
use serde_json::Value;

use super::{common, failure, EngineFailure, Outcome};

fn push(out: &mut Vec<Measurement>, value: &Value, role: Role, unit: Unit, measure: Measure) {
    if let Some(quantity) = common::quantity(value) {
        out.push(Measurement::new(
            role,
            unit,
            quantity,
            measure,
            Source::VendorReply,
        ));
    }
}

pub(in crate::openai) fn transcription(usage: &Value, item_id: &str) -> Vec<Measurement> {
    let mut out = Vec::new();
    match usage["type"].as_str() {
        Some("duration") => push(
            &mut out,
            &usage["seconds"],
            Role::InputAudio,
            Unit::Second,
            Measure::Billed,
        ),
        Some("tokens") => {
            input_tokens(&mut out, usage);
            push(
                &mut out,
                &usage["output_tokens"],
                Role::Output,
                Unit::Token,
                Measure::Observed,
            );
            log_unmapped(
                usage,
                "conversation.item.input_audio_transcription.completed",
                item_id,
                "gpt-live-transcribe",
            );
        }
        _ if !usage.is_null() => log_unknown_numbers(
            usage,
            "conversation.item.input_audio_transcription.completed",
            item_id,
            "gpt-live-transcribe",
        ),
        _ => {}
    }
    out
}

pub(in crate::openai) fn response(usage: &Value, id: &str) -> Vec<Measurement> {
    let mut out = Vec::new();
    input_tokens(&mut out, usage);
    let details = &usage["output_token_details"];
    if common::quantity(&details["audio_tokens"]).is_some()
        || common::quantity(&details["text_tokens"]).is_some()
    {
        push(
            &mut out,
            &details["audio_tokens"],
            Role::OutputAudio,
            Unit::Token,
            Measure::Observed,
        );
        push(
            &mut out,
            &details["text_tokens"],
            Role::Output,
            Unit::Token,
            Measure::Observed,
        );
    } else {
        push(
            &mut out,
            &usage["output_tokens"],
            Role::Output,
            Unit::Token,
            Measure::Observed,
        );
    }
    log_unmapped(usage, "response.done", id, super::SESSION_MODEL);
    out
}

fn input_tokens(out: &mut Vec<Measurement>, usage: &Value) {
    let details = &usage["input_token_details"];
    let fields = [
        ("audio_tokens", Role::InputAudio),
        ("text_tokens", Role::Input),
        ("image_tokens", Role::InputImage),
    ];
    if fields
        .iter()
        .any(|(field, _)| common::quantity(&details[*field]).is_some())
    {
        for (field, role) in fields {
            push(out, &details[field], role, Unit::Token, Measure::Observed);
        }
    } else {
        push(
            out,
            &usage["input_tokens"],
            Role::Input,
            Unit::Token,
            Measure::Observed,
        );
    }
    // Cache figures describe subsets of input, not an additional input total.
    // Preserve their named roles rather than adding them to the input figures.
    let cached = &details["cached_tokens_details"];
    if ["audio_tokens", "text_tokens", "image_tokens"]
        .iter()
        .any(|field| common::quantity(&cached[*field]).is_some())
    {
        push(
            out,
            &cached["audio_tokens"],
            Role::CachedInputAudio,
            Unit::Token,
            Measure::Observed,
        );
        push(
            out,
            &cached["text_tokens"],
            Role::CacheRead,
            Unit::Token,
            Measure::Observed,
        );
        push(
            out,
            &cached["image_tokens"],
            Role::CacheRead,
            Unit::Token,
            Measure::Observed,
        );
    } else {
        push(
            out,
            &details["cached_tokens"],
            Role::CacheRead,
            Unit::Token,
            Measure::Observed,
        );
    }
}

fn log_unmapped(usage: &Value, event_type: &str, item_id: &str, model: &str) {
    // There is no contract role for total_tokens, and unknown usage schemas cannot
    // safely be copied to logs: vendor strings can contain private input.
    if let Some(quantity) = common::quantity(&usage["total_tokens"]) {
        tracing::warn!(
            event_type,
            item_id,
            model,
            total_tokens = quantity,
            "unmapped vendor usage total"
        );
    }
}

fn log_unknown_numbers(usage: &Value, event_type: &str, item_id: &str, model: &str) {
    if let Some(quantity) = common::quantity(usage) {
        tracing::warn!(
            event_type,
            item_id,
            model,
            usage_quantity = quantity,
            "unmapped vendor usage quantity"
        );
    } else {
        match usage {
            Value::Object(fields) => {
                for value in fields.values() {
                    log_unknown_numbers(value, event_type, item_id, model);
                }
            }
            Value::Array(values) => {
                for value in values {
                    log_unknown_numbers(value, event_type, item_id, model);
                }
            }
            _ => {}
        }
    }
}

pub(in crate::openai) fn accumulate(
    totals: &mut Vec<Measurement>,
    incoming: &[Measurement],
) -> Result<(), EngineFailure> {
    for measurement in incoming {
        if let Some(total) = totals.iter_mut().find(|total| {
            total.role == measurement.role
                && total.unit == measurement.unit
                && total.measure == measurement.measure
                && total.source == measurement.source
        }) {
            total.quantity = add(&total.quantity, &measurement.quantity)
                .ok_or_else(|| failure(Outcome::MalformedReply, None))?;
        } else {
            totals.push(measurement.clone());
        }
    }
    Ok(())
}

fn add(a: &str, b: &str) -> Option<String> {
    fn nanos(value: &str) -> Option<u128> {
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        whole
            .parse::<u128>()
            .ok()?
            .checked_mul(1_000_000_000)?
            .checked_add(format!("{fraction:0<9}").parse::<u128>().ok()?)
    }
    let sum = nanos(a)?.checked_add(nanos(b)?)?;
    let value = format!("{}.{:09}", sum / 1_000_000_000, sum % 1_000_000_000);
    let value = value.trim_end_matches('0').trim_end_matches('.').to_owned();
    decimal_is_valid(&value).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_sums_preserve_vendor_precision_and_reject_unrepresentable_totals() {
        assert_eq!(
            add("0.100000001", "0.200000002").as_deref(),
            Some("0.300000003")
        );
        assert_eq!(add("0", "0").as_deref(), Some("0"));
        assert!(add("9223372036854775807", "1").is_none());
    }

    #[test]
    fn unrecognized_usage_and_invalid_quantities_do_not_invent_measurements() {
        // https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed
        // Unknown units are deliberately outside the documented duration/tokens variants.
        for body in [
            r#"{"type":"unknown","units":4,"note":"private input"}"#,
            r#"{"type":"duration","seconds":-1}"#,
            r#"{"type":"duration","seconds":0.0000000001}"#,
            "null",
        ] {
            let usage = crate::engine::http::exact_json(body.as_bytes()).unwrap();
            assert!(transcription(&usage, "item_fixture").is_empty());
        }
    }
}
