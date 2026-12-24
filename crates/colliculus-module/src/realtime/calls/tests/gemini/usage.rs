use super::super::*;
use crate::realtime::calls::gemini::usage::{camera, read, read_duplex};
use colliculus_engines::gemini_live::LiveModel;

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

/// The end total each model's test call reported, and what it bills.
pub(super) fn probe_for(
    model: LiveModel,
    seq: u64,
) -> (CallReportBody, [(&'static str, &'static str); 6]) {
    match model {
        LiveModel::Live1 => (probe(seq), PROBE_COUNTS),
        LiveModel::Duplex1 => (
            report(
                seq,
                vec![duplex("interaction.completed", json!(19), json!(69))],
            ),
            DUPLEX_COUNTS,
        ),
    }
}

const DUPLEX_COUNTS: [(&str, &str); 6] = [
    ("input_audio", "88"),
    ("input_video", "69"),
    ("input", "700"),
    ("output", "8"),
    ("reasoning", "118"),
    ("cache_read", "500"),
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

/// The camera test on Duplex: 19 seconds without and 69 with the camera.
/// The token breakdown is invented; only its shape was recorded.
fn duplex(kind: &str, audio: Value, audio_video: Value) -> Value {
    json!({
        "interaction_id": "invented-interaction",
        "event_type": kind,
        "usage": {
            "total_audio_seconds": audio,
            "total_audio_video_seconds": audio_video,
            "total_tokens": 4031,
            "total_input_tokens": 3865,
            "input_tokens_by_modality": [
                {"modality": "text", "tokens": 1200},
                {"modality": "audio", "tokens": 1665},
                {"modality": "video", "tokens": 1000}
            ],
            "total_cached_tokens": 806,
            "cached_tokens_by_modality": [
                {"modality": "text", "tokens": 500},
                {"modality": "audio", "tokens": 306}
            ],
            "total_output_tokens": 48,
            "output_tokens_by_modality": [
                {"modality": "text", "tokens": 8},
                {"modality": "audio", "tokens": 40}
            ],
            "total_tool_use_tokens": 0,
            "total_thought_tokens": 118
        }
    })
}

fn quantities(
    measurements: &[cortexkit_role_media::usage::Measurement],
) -> Vec<(&str, &str, &str)> {
    use cortexkit_role_media::usage::{Measure, Source, Unit};
    measurements
        .iter()
        .map(|m| {
            assert_eq!(m.measure, Measure::Billed);
            assert_eq!(m.source, Source::VendorReply);
            let unit = match m.unit {
                Unit::Second => "second",
                Unit::Token => "token",
                _ => panic!("unexpected unit"),
            };
            (m.role.as_str(), unit, m.quantity.as_str())
        })
        .collect()
}

#[test]
fn duplex_bills_seconds_and_text_and_leaves_sound_and_picture_tokens_out() {
    let last = duplex("interaction.completed", json!(19), json!(69));
    let running = |audio, video| duplex("interaction.status_update", json!(audio), json!(video));
    let expected = [
        ("input_audio", "second", "88"),
        ("input_video", "second", "69"),
        ("input", "token", "700"),
        ("output", "token", "8"),
        ("reasoning", "token", "118"),
        ("cache_read", "token", "500"),
    ];
    let (measurements, incomplete) = read_duplex(&[
        report(3, vec![running(19, 40)]),
        report(9, vec![last.clone()]),
        report(12, vec![running(500, 500)]),
    ]);
    assert_eq!(quantities(&measurements), expected);
    assert_eq!(counts(&measurements), DUPLEX_COUNTS);
    assert!(!incomplete);

    // Without the end total, the newest running total stands, by sequence.
    let (measurements, incomplete) = read_duplex(&[
        report(7, vec![running(19, 0), running(19, 10)]),
        report(4, vec![running(15, 0)]),
    ]);
    assert_eq!(
        quantities(&measurements)[..2],
        [
            ("input_audio", "second", "29"),
            ("input_video", "second", "10")
        ]
    );
    assert!(incomplete);

    // No camera, no camera seconds.
    let (measurements, _) = read_duplex(&[report(
        1,
        vec![duplex("interaction.completed", json!(15), json!(0))],
    )]);
    assert_eq!(
        quantities(&measurements)[..2],
        [("input_audio", "second", "15"), ("input", "token", "700")]
    );
}

#[test]
fn duplex_keeps_fractions_of_seconds_exact() {
    for (audio, video, audio_quantity, video_quantity) in [
        (json!(19.1), json!(69.2), "88.3", "69.2"),
        // Adding these as floating point numbers gives 0.30000000000000004.
        (json!(0.1), json!(0.2), "0.3", "0.2"),
        (json!(1.25), json!(2.75), "4", "2.75"),
        (
            json!(0.000_000_001),
            json!(3_600.123_456_789),
            "3600.12345679",
            "3600.123456789",
        ),
        (json!(86_400), json!(0.5), "86400.5", "0.5"),
    ] {
        let event = duplex("interaction.completed", audio, video);
        let (measurements, _) = read_duplex(&[report(1, vec![event])]);
        assert_eq!(
            quantities(&measurements)[..2],
            [
                ("input_audio", "second", audio_quantity),
                ("input_video", "second", video_quantity)
            ]
        );
    }
}

#[test]
fn duplex_never_bills_tokens_that_may_be_sound_or_picture() {
    let read = |change: &dyn Fn(&mut Value)| {
        let mut event = duplex("interaction.completed", json!(19), json!(69));
        change(&mut event["usage"]);
        let (measurements, incomplete) = read_duplex(&[report(1, vec![event])]);
        assert!(!incomplete);
        quantities(&measurements)
            .into_iter()
            .filter(|(_, unit, _)| *unit == "token")
            .map(|(role, _, quantity)| (role.to_owned(), quantity.parse().unwrap()))
            .collect::<Vec<(String, u64)>>()
    };
    let tokens = |expected: &[(&str, u64)]| {
        expected
            .iter()
            .map(|(role, count)| ((*role).to_owned(), *count))
            .collect::<Vec<_>>()
    };
    let remove = |usage: &mut Value, key: &str| {
        usage.as_object_mut().unwrap().remove(key).unwrap();
    };
    // Input or output without a breakdown bills no tokens for that side.
    assert_eq!(
        read(&|usage| remove(usage, "input_tokens_by_modality")),
        tokens(&[("output", 8), ("reasoning", 118)])
    );
    assert_eq!(
        read(&|usage| remove(usage, "output_tokens_by_modality")),
        tokens(&[("input", 700), ("reasoning", 118), ("cache_read", 500)])
    );
    // Cached tokens of an unnamed kind count as cached text, the lower price.
    assert_eq!(
        read(&|usage| remove(usage, "cached_tokens_by_modality")),
        tokens(&[
            ("input", 394),
            ("output", 8),
            ("reasoning", 118),
            ("cache_read", 806)
        ])
    );
    assert_eq!(
        read(&|usage| {
            remove(usage, "cached_tokens_by_modality");
            usage["total_cached_tokens"] = json!(3000);
        }),
        tokens(&[("output", 8), ("reasoning", 118), ("cache_read", 1200)])
    );
}

#[test]
fn duplex_does_not_take_a_total_without_seconds_for_the_end_total() {
    let mut last = duplex("interaction.completed", json!(null), json!(null));
    let running = duplex("interaction.status_update", json!(19), json!(10));
    let events = vec![running, last.clone()];
    let (measurements, incomplete) = read_duplex(&[report(1, events)]);
    assert!(incomplete);
    assert_eq!(
        quantities(&measurements)[0],
        ("input_audio", "second", "29")
    );

    for bad in [json!(-1), json!(1e300)] {
        last["usage"]["total_audio_seconds"] = bad;
        let (measurements, incomplete) = read_duplex(&[report(1, vec![last.clone()])]);
        assert!(incomplete && measurements.is_empty());
    }
}

#[test]
fn duplex_tells_the_camera_by_its_seconds() {
    for (with_camera, expected) in [(json!(69), Some(true)), (json!(0), Some(false))] {
        let mut ended = duplex("interaction.completed", json!(19), with_camera);
        let kinds = &mut ended["usage"]["input_tokens_by_modality"];
        kinds.as_array_mut().unwrap().pop();
        assert_eq!(camera(&[report(1, vec![ended])]), expected);
    }
}
