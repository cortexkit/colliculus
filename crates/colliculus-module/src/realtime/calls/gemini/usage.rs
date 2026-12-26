use colliculus_engines::gemini_live::{LiveModel, UsageReader};
use cortexkit_role_media::{
    realtime::CallReportBody,
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Modality {
    modality: String,
    tokens: u64,
}

#[derive(Deserialize)]
struct Usage {
    #[serde(rename = "total_tokens")]
    _total_tokens: Option<u64>,
    total_input_tokens: Option<u64>,
    input_tokens_by_modality: Option<Vec<Modality>>,
    total_cached_tokens: Option<u64>,
    cached_tokens_by_modality: Option<Vec<Modality>>,
    total_output_tokens: Option<u64>,
    output_tokens_by_modality: Option<Vec<Modality>>,
    total_thought_tokens: Option<u64>,
    total_tool_use_tokens: Option<u64>,
    total_audio_seconds: Option<serde_json::Number>,
    total_audio_video_seconds: Option<serde_json::Number>,
}

const ROLES: [&str; 9] = [
    "input",
    "input_audio",
    "input_video",
    "output",
    "output_audio",
    "reasoning",
    "cache_read",
    "cached_input_audio",
    "cached_input_video",
];

#[derive(Default)]
struct Dropped {
    undecodable_events: u64,
    uncategorized_cached_tokens: u64,
    unknown_modality_tokens: u64,
    tool_use_tokens: u64,
    seconds_totals: u64,
}

/// What one usage event bills. The seconds are kept in nanoseconds, the finest
/// fraction a usage record can carry; only Duplex is billed by them.
#[derive(Clone, Copy, Default)]
struct Billed {
    tokens: [u64; ROLES.len()],
    /// All connected time, with or without the camera.
    audio_nanos: u64,
    /// The part of it with the camera on, billed on top.
    video_nanos: u64,
}

/// The reader for a model's own way of billing.
pub(super) fn reader(model: LiveModel) -> UsageReader {
    match model {
        LiveModel::Live1 => read,
        LiveModel::Duplex1 => read_duplex,
    }
}

pub(in crate::realtime::calls) fn read(reports: &[CallReportBody]) -> (Vec<Measurement>, bool) {
    read_with(reports, |usage, dropped| Some(usage.live_1(dropped)))
}

pub(in crate::realtime::calls) fn read_duplex(
    reports: &[CallReportBody],
) -> (Vec<Measurement>, bool) {
    read_with(reports, Usage::duplex_1)
}

/// Which reported events count is the same for both models; `bill` turns one
/// event into what its model bills, or `None` when it can't be read.
fn read_with(
    reports: &[CallReportBody],
    bill: fn(Usage, &mut Dropped) -> Option<Billed>,
) -> (Vec<Measurement>, bool) {
    let mut completed = None;
    let mut running = None;
    let mut deltas = Billed::default();
    let mut dropped = Dropped::default();
    for report in reports {
        for event in &report.usage {
            let total = match event["event_type"].as_str() {
                Some("interaction.completed") => Some(&mut completed),
                Some("interaction.status_update") => Some(&mut running),
                Some("usage_update") => None,
                _ => continue,
            };
            let Some(usage) = event.get("usage") else {
                // Status updates without usage only report interaction state.
                continue;
            };
            let Some(billed) = Usage::deserialize(usage)
                .ok()
                .and_then(|usage| bill(usage, &mut dropped))
            else {
                dropped.undecodable_events += 1;
                continue;
            };
            if let Some(total) = total {
                // Arrival order is not sequence order. Within a report the
                // last usage-bearing event of a given kind wins.
                if total.as_ref().is_none_or(|(seq, _)| report.seq >= *seq) {
                    *total = Some((report.seq, billed));
                }
            } else {
                for (sum, count) in deltas.tokens.iter_mut().zip(billed.tokens) {
                    add(sum, count);
                }
                add(&mut deltas.audio_nanos, billed.audio_nanos);
                add(&mut deltas.video_nanos, billed.video_nanos);
            }
        }
    }
    if dropped.undecodable_events != 0
        || dropped.uncategorized_cached_tokens != 0
        || dropped.unknown_modality_tokens != 0
        || dropped.tool_use_tokens != 0
        || dropped.seconds_totals != 0
    {
        tracing::warn!(
            undecodable_events = dropped.undecodable_events,
            uncategorized_cached_tokens = dropped.uncategorized_cached_tokens,
            unknown_modality_tokens = dropped.unknown_modality_tokens,
            tool_use_tokens = dropped.tool_use_tokens,
            seconds_totals = dropped.seconds_totals,
            "Gemini usage omitted unsupported or invalid counts"
        );
    }
    let incomplete = completed.is_none();
    let billed = completed.or(running).map_or(deltas, |(_, billed)| billed);
    let measurement = |role, unit, quantity| {
        Measurement::new(role, unit, quantity, Measure::Billed, Source::VendorReply)
    };
    let seconds = [
        (MeasurementRole::InputAudio, billed.audio_nanos),
        (MeasurementRole::InputVideo, billed.video_nanos),
    ]
    .into_iter()
    .filter(|(_, nanos)| *nanos != 0)
    .map(|(role, nanos)| measurement(role, Unit::Second, seconds(nanos)));
    let tokens = ROLES
        .iter()
        .zip(billed.tokens)
        .filter(|(_, count)| *count != 0)
        .map(|(role, count)| {
            measurement(MeasurementRole::new(*role), Unit::Token, count.to_string())
        });
    (seconds.chain(tokens).collect(), incomplete)
}

/// How much longer than the call the phone may have been connected to Google: it
/// connects a moment before it can report the call as started.
const CONNECTED_EARLIER_MS: u64 = 5_000;

/// The seconds come from Google, but through the phone, and a wrong number would
/// reach a spending limit too early. Nobody is connected for longer than the call
/// lasted, so more than that is cut and the record marked incomplete.
pub(super) fn cap_seconds(
    (mut measurements, mut incomplete): (Vec<Measurement>, bool),
    call_ms: u64,
) -> (Vec<Measurement>, bool) {
    let most = call_ms
        .saturating_add(CONNECTED_EARLIER_MS)
        .saturating_mul(1_000_000);
    for measurement in &mut measurements {
        if measurement.unit == Unit::Second
            && decimal_nanos(&measurement.quantity).is_none_or(|nanos| nanos > most)
        {
            measurement.quantity = seconds(most);
            incomplete = true;
        }
    }
    (measurements, incomplete)
}

/// Whether the camera was on, or `None` when the reports don't say. Counted
/// pictures prove that it was. That it was not needs the vendor's final
/// total, split by kind, with nothing in it but text and sound.
pub(in crate::realtime::calls) fn camera(reports: &[CallReportBody]) -> Option<bool> {
    let mut total = None;
    for report in reports {
        for event in &report.usage {
            let completed = match event["event_type"].as_str() {
                Some("interaction.completed") => true,
                Some("interaction.status_update" | "usage_update") => false,
                _ => continue,
            };
            let Some(usage) = event.get("usage") else {
                continue;
            };
            let pictures = Usage::deserialize(usage)
                .ok()
                .and_then(|usage| usage.pictures());
            if pictures == Some(true) {
                return pictures;
            }
            if completed && total.is_none_or(|(seq, _)| report.seq >= seq) {
                total = Some((report.seq, pictures));
            }
        }
    }
    total.and_then(|(_, pictures)| pictures)
}

impl Usage {
    /// Whether pictures were sent in, or `None` when these counts leave it open.
    fn pictures(&self) -> Option<bool> {
        let input = self.input_tokens_by_modality.as_ref();
        let sent = |kinds: &[&str]| {
            input
                .into_iter()
                .chain(&self.cached_tokens_by_modality)
                .flatten()
                .any(|count| count.tokens > 0 && kinds.contains(&count.modality.as_str()))
        };
        if sent(&["image", "video"]) {
            return Some(true);
        }
        // Duplex counts no picture tokens, but the seconds with and without it.
        if let (Some(_), Some(video)) = (&self.total_audio_seconds, &self.total_audio_video_seconds)
        {
            return nanos(Some(video.clone())).map(|video| video > 0);
        }
        let known = |count: &Modality| {
            count.tokens == 0 || matches!(count.modality.as_str(), "text" | "audio")
        };
        (input?.iter().all(known) && self.total_audio_video_seconds.is_none()).then_some(false)
    }

    fn live_1(self, dropped: &mut Dropped) -> Billed {
        let input = split(
            self.input_tokens_by_modality,
            self.total_input_tokens.unwrap_or(0),
            ["text", "audio", "image"],
            dropped,
        );
        let [text_out, audio_out] = split(
            self.output_tokens_by_modality,
            self.total_output_tokens.unwrap_or(0),
            ["text", "audio"],
            dropped,
        );
        // A vendor total cannot tell us which input role should be reduced.
        let cached = split(
            self.cached_tokens_by_modality,
            0,
            ["text", "audio", "image"],
            dropped,
        );
        let split_total = cached.iter().copied().fold(0u64, u64::saturating_add);
        add(
            &mut dropped.uncategorized_cached_tokens,
            self.total_cached_tokens
                .unwrap_or(0)
                .saturating_sub(split_total),
        );
        add(
            &mut dropped.tool_use_tokens,
            self.total_tool_use_tokens.unwrap_or(0),
        );
        add(
            &mut dropped.seconds_totals,
            u64::from(self.total_audio_seconds.is_some())
                + u64::from(self.total_audio_video_seconds.is_some()),
        );
        let mut counts = [0; ROLES.len()];
        for (index, (input, cached)) in input.into_iter().zip(cached).enumerate() {
            if let Some(uncached) = input.checked_sub(cached) {
                counts[index] = uncached;
                counts[index + 6] = cached;
            } else {
                counts[index] = input;
                add(&mut dropped.uncategorized_cached_tokens, cached);
            }
        }
        counts[3] = text_out;
        counts[4] = audio_out;
        counts[5] = self.total_thought_tokens.unwrap_or(0);
        Billed {
            tokens: counts,
            ..Billed::default()
        }
    }

    /// Google bills Duplex's sound and picture by the second and only text and
    /// thoughts by the token. Tokens it reports without saying what they are may
    /// be sound or picture, which the seconds already pay for, so they are never
    /// billed: a missing breakdown can only make the record too low.
    fn duplex_1(self, dropped: &mut Dropped) -> Option<Billed> {
        if self.total_audio_seconds.is_none() && self.total_audio_video_seconds.is_none() {
            // Without the seconds this isn't a total for the call: as the final
            // report it would make a record without the main charge look complete.
            return None;
        }
        let audio_only = nanos(self.total_audio_seconds)?;
        let with_video = nanos(self.total_audio_video_seconds)?;
        // The two totals exclude each other. The camera's rate is an addition to
        // the audio rate, so its seconds count in both roles.
        let audio_nanos = audio_only
            .checked_add(with_video)
            .filter(|nanos| i64::try_from(*nanos).is_ok())?;

        let input = text(
            self.input_tokens_by_modality,
            self.total_input_tokens,
            dropped,
        );
        let output = text(
            self.output_tokens_by_modality,
            self.total_output_tokens,
            dropped,
        );
        // Cached text costs less than uncached text. Cached tokens of an unnamed
        // kind may be text, so count them as such, up to the text there was.
        let (mut listed_text, mut listed_other) = (0, 0);
        for Modality { modality, tokens } in self.cached_tokens_by_modality.iter().flatten() {
            let sum = if modality == "text" {
                &mut listed_text
            } else {
                &mut listed_other
            };
            add(sum, *tokens);
        }
        let cached: u64 = self
            .total_cached_tokens
            .unwrap_or(0)
            .saturating_sub(listed_other)
            .max(listed_text)
            .min(input);
        add(
            &mut dropped.tool_use_tokens,
            self.total_tool_use_tokens.unwrap_or(0),
        );
        let mut tokens = [0; ROLES.len()];
        tokens[0] = input - cached;
        tokens[3] = output;
        tokens[5] = self.total_thought_tokens.unwrap_or(0);
        tokens[6] = cached;
        Some(Billed {
            tokens,
            audio_nanos,
            video_nanos: with_video,
        })
    }
}

/// The text tokens of a breakdown. Sound and picture are covered by the billed
/// seconds; anything else in the total is counted as dropped.
fn text(details: Option<Vec<Modality>>, total: Option<u64>, dropped: &mut Dropped) -> u64 {
    let mut text = 0;
    let mut named = 0;
    for Modality { modality, tokens } in details.into_iter().flatten() {
        match modality.as_str() {
            "text" => {
                add(&mut text, tokens);
                add(&mut named, tokens);
            }
            "audio" | "image" | "video" => add(&mut named, tokens),
            _ if total.is_none() => add(&mut dropped.unknown_modality_tokens, tokens),
            _ => {}
        }
    }
    add(
        &mut dropped.unknown_modality_tokens,
        total.unwrap_or(0).saturating_sub(named),
    );
    text
}

/// A reported number of seconds as nanoseconds, exactly up to the nine decimals
/// a usage record can carry. A missing number is zero; `None` if it isn't a
/// possible duration.
fn nanos(seconds: Option<serde_json::Number>) -> Option<u64> {
    let Some(seconds) = seconds else {
        return Some(0);
    };
    if let Some(whole) = seconds.as_u64() {
        return whole.checked_mul(1_000_000_000);
    }
    let value = seconds.as_f64().filter(|value| *value >= 0.0)?;
    // Printing gives the shortest decimal that reads back as the same number,
    // which is the one Google sent, and never an exponent.
    decimal_nanos(&value.to_string())
}

/// A plain decimal count of seconds as nanoseconds. Digits after the ninth decimal
/// are dropped; `None` if it's no such number or too large.
fn decimal_nanos(decimal: &str) -> Option<u64> {
    let (whole, fraction) = decimal.split_once('.').unwrap_or((decimal, ""));
    let fraction = &fraction[..fraction.len().min(9)];
    whole
        .parse::<u64>()
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(format!("{fraction:0<9}").parse().ok()?)
}

/// Nanoseconds as a plain decimal count of seconds, with no trailing zeros.
fn seconds(nanos: u64) -> String {
    let (whole, fraction) = (nanos / 1_000_000_000, nanos % 1_000_000_000);
    if fraction == 0 {
        return whole.to_string();
    }
    format!("{whole}.{fraction:09}")
        .trim_end_matches('0')
        .to_owned()
}

fn split<const N: usize>(
    details: Option<Vec<Modality>>,
    total: u64,
    modalities: [&str; N],
    dropped: &mut Dropped,
) -> [u64; N] {
    let mut counts = [0; N];
    if let Some(details) = details {
        for Modality { modality, tokens } in details {
            if let Some(index) = modalities.iter().position(|name| *name == modality) {
                add(&mut counts[index], tokens);
            } else {
                add(&mut dropped.unknown_modality_tokens, tokens);
            }
        }
    } else {
        counts[0] = total;
    }
    counts
}

fn add(sum: &mut u64, value: u64) {
    *sum = sum.saturating_add(value);
}
