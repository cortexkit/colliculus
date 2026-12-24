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

pub(in crate::realtime::calls) fn read(reports: &[CallReportBody]) -> (Vec<Measurement>, bool) {
    let mut completed = None;
    let mut running = None;
    let mut deltas = [0; ROLES.len()];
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
            let Ok(usage) = Usage::deserialize(usage) else {
                dropped.undecodable_events += 1;
                continue;
            };
            let counts = usage.counts(&mut dropped);
            if let Some(total) = total {
                // Arrival order is not sequence order. Within a report the
                // last usage-bearing event of a given kind wins.
                if total.as_ref().is_none_or(|(seq, _)| report.seq >= *seq) {
                    *total = Some((report.seq, counts));
                }
            } else {
                for (sum, count) in deltas.iter_mut().zip(counts) {
                    add(sum, count);
                }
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
    let counts = completed.or(running).map_or(deltas, |(_, counts)| counts);
    let measurements = ROLES
        .iter()
        .zip(counts)
        .filter(|(_, count)| *count != 0)
        .map(|(role, count)| {
            Measurement::new(
                MeasurementRole::new(*role),
                Unit::Token,
                count.to_string(),
                Measure::Billed,
                Source::VendorReply,
            )
        })
        .collect();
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
        let known = |count: &Modality| {
            count.tokens == 0 || matches!(count.modality.as_str(), "text" | "audio")
        };
        (input?.iter().all(known) && self.total_audio_video_seconds.is_none()).then_some(false)
    }

    fn counts(self, dropped: &mut Dropped) -> [u64; ROLES.len()] {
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
        counts
    }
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
