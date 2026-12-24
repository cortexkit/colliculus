use super::super::*;
use crate::realtime::calls::gemini::usage::{camera, read};

pub(super) fn probe(seq: u64) -> CallReportBody {
    CallReportBody::new(
        seq,
        vec![json!({
            "interaction_id": "invented-interaction",
            "event_type": "interaction.completed",
            "usage": {
                "total_input_tokens": 15949,
                "input_tokens_by_modality": [
                    {"modality": "text", "tokens": 8433},
                    {"modality": "audio", "tokens": 5008},
                    {"modality": "image", "tokens": 2508}
                ],
                "total_output_tokens": 841,
                "output_tokens_by_modality": [
                    {"modality": "text", "tokens": 52},
                    {"modality": "audio", "tokens": 789}
                ],
                "total_thought_tokens": 1536
            }
        })],
        vec![],
        vec![],
    )
}

pub(super) fn counts(
    measurements: &[cortexkit_role_media::usage::Measurement],
) -> Vec<(&str, &str)> {
    measurements
        .iter()
        .map(|m| (m.role.as_str(), m.quantity.as_str()))
        .collect()
}

pub(super) const PROBE_COUNTS: [(&str, &str); 6] = [
    ("input", "8433"),
    ("input_audio", "5008"),
    ("input_video", "2508"),
    ("output", "52"),
    ("output_audio", "789"),
    ("reasoning", "1536"),
];

fn total(kind: &str, tokens: u64) -> Value {
    json!({
        "interaction_id": "invented-interaction",
        "event_type": kind,
        "status": "in_progress",
        "usage": {"total_input_tokens": tokens, "input_tokens_by_modality": [{"modality":"text", "tokens":tokens}]}
    })
}

fn report(seq: u64, usage: Vec<Value>) -> CallReportBody {
    CallReportBody::new(seq, usage, vec![], vec![])
}

#[test]
fn gemini_completed_usage_wins_by_sequence_not_arrival_or_event_kind_mix() {
    let (measurements, incomplete) = read(&[
        report(3, vec![total("usage_update", 10)]),
        probe(6),
        report(2, vec![total("interaction.completed", 5)]),
        report(
            7,
            vec![
                total("interaction.status_update", 310),
                total("usage_update", 4),
            ],
        ),
    ]);
    assert_eq!(counts(&measurements), PROBE_COUNTS);
    assert!(!incomplete);
    assert!(matches!(
        measurements[2].role,
        cortexkit_role_media::usage::MeasurementRole::InputVideo
    ));
    assert!(matches!(
        measurements[5].role,
        cortexkit_role_media::usage::MeasurementRole::Unknown(_)
    ));
}

#[test]
fn the_camera_is_known_only_from_pictures_or_a_final_total_split_by_kind() {
    let spoken = |seq| report(seq, vec![total("interaction.completed", 5)]);
    let edited = |edit: fn(&mut Value)| {
        let mut body = spoken(3);
        edit(&mut body.usage[0]["usage"]);
        body
    };
    assert_eq!(camera(&[probe(1)]), Some(true));
    // A picture counted earlier in the call is enough.
    let mut running = probe(1);
    running.usage[0]["event_type"] = json!("interaction.status_update");
    assert_eq!(camera(&[running, spoken(2)]), Some(true));
    assert_eq!(camera(&[spoken(2)]), Some(false));

    assert_eq!(camera(&[]), None);
    let unfinished = report(1, vec![total("interaction.status_update", 5)]);
    assert_eq!(camera(&[unfinished]), None);
    for unclear in [
        edited(|usage| usage["input_tokens_by_modality"] = Value::Null),
        edited(|usage| {
            usage["input_tokens_by_modality"][0]["modality"] = json!("invented-kind");
        }),
        edited(|usage| usage["total_audio_video_seconds"] = json!(30.25)),
        edited(|usage| usage["total_input_tokens"] = json!("9000")),
    ] {
        assert_eq!(camera(&[spoken(2), unclear]), None);
    }
}

#[test]
fn gemini_running_totals_win_over_deltas_and_only_valid_deltas_are_summed() {
    let known_good = report(5, vec![total("usage_update", 17), total("usage_update", 8)]);
    let bad = report(
        4,
        vec![
            json!({"event_type":"usage_update","usage":{"total_input_tokens":"9000","total_thought_tokens":20}}),
            total("usage_update", 1),
        ],
    );
    let (measurements, incomplete) = read(&[bad.clone(), known_good.clone()]);
    assert!(incomplete);
    assert_eq!(counts(&measurements), [("input", "26")]);

    let (measurements, incomplete) = read(&[
        report(
            3,
            vec![
                total("interaction.status_update", 136),
                total("interaction.status_update", 310),
            ],
        ),
        known_good,
        report(1, vec![total("interaction.status_update", 99)]),
        bad,
    ]);
    assert!(incomplete);
    assert_eq!(counts(&measurements), [("input", "310")]);
}

#[test]
fn gemini_cached_usage_needs_a_valid_split_and_drops_other_dimensions() {
    let mut completed = probe(1);
    let usage = &mut completed.usage[0]["usage"];
    usage["total_cached_tokens"] = json!(9011);
    usage["cached_tokens_by_modality"] = json!([
        {"modality":"text", "tokens":100},
        {"modality":"audio", "tokens":9000},
        {"modality":"image", "tokens":11}
    ]);
    usage["output_tokens_by_modality"]
        .as_array_mut()
        .unwrap()
        .push(json!({"modality":"future", "tokens":42}));
    usage["total_tool_use_tokens"] = json!(400);
    usage["total_audio_video_seconds"] = json!(30.25);
    let (measurements, _) = read(&[completed]);
    assert_eq!(
        counts(&measurements),
        [
            ("input", "8333"),
            ("input_audio", "5008"),
            ("input_video", "2497"),
            ("output", "52"),
            ("output_audio", "789"),
            ("reasoning", "1536"),
            ("cache_read", "100"),
            ("cached_input_video", "11"),
        ]
    );

    let mut unsplit = probe(1);
    unsplit.usage[0]["usage"]["total_cached_tokens"] = json!(1000);
    let (measurements, _) = read(&[unsplit]);
    assert_eq!(counts(&measurements), PROBE_COUNTS);
}
