use super::*;
use serde_json::{json, Value};

// Seed values and catalog.get negative answers from fusiform at
// 6ee693a6b093b0d488cfb06ec2ca3bf57bbe4925 (fusiform-protocol 0.55.0).
// The unknown-model ERROR envelope is code and message, as emitted by
// fusiform-module/src/route.rs (RouteError) and src/lib.rs (HandlerOutcome::Error).
const SEED: &str = include_str!("seed-fixture.json");
const BATCH1: &str = include_str!("fusiform-batch1.json");

fn selected<'a>(rows: &'a [EngineRow], provider: &str, model: &str) -> &'a EngineRow {
    rows.iter()
        .find(|row| row.engine.provider == provider && row.engine.model == model)
        .unwrap()
}

fn source_row(provider: &str, model: &str) -> Value {
    COMPILED_ROWS
        .iter()
        .flat_map(|source| serde_json::from_str::<Vec<Value>>(source).unwrap())
        .find(|row| row["provider"] == provider && row["model"] == model)
        .unwrap()
}

#[test]
fn compiled_rows_match_seed_bases_rate_keys_and_endpoints() {
    let fixture: Value = serde_json::from_str(SEED).unwrap();
    let rows = compiled_rows().unwrap();
    let google_transcription: Vec<_> = rows
        .iter()
        .filter(|row| row.engine.provider == "google" && row.engine.kind == Kind::Transcribe)
        .collect();
    assert_eq!(google_transcription.len(), 2);
    assert_eq!(google_transcription[0].engine.model, "gemini-4-hydrogen");
    assert_eq!(
        google_transcription[1].engine.model,
        "gemini-3.5-transcribe"
    );
    assert_eq!(
        google_transcription[0].knobs.thinking_level.as_deref(),
        Some("low")
    );
    assert_eq!(
        rows[0].key(),
        (Kind::Transcribe, "openai".into(), "gpt-transcribe".into())
    );
    for pinned in fixture["engines"].as_array().unwrap() {
        let row = selected(
            &rows,
            pinned["provider"].as_str().unwrap(),
            pinned["model"].as_str().unwrap(),
        );
        assert_eq!(row.engine.provider, pinned["provider"]);
        assert_eq!(row.engine.model, pinned["model"]);
        assert_eq!(json!(row.rate_keys), pinned["rate_keys"]);
        let base = seed_wire_api(&row.engine.provider).unwrap();
        assert_eq!(base, pinned["wire_api"]);
        assert_eq!(request_url(base, row), pinned["url"]);
    }
    assert_eq!(fixture["retired"]["resolved_at_ms"], -1);
    assert_eq!(
        fixture["retired"]["retired"][0]["model"],
        "poe/google/veo-3"
    );
    assert_eq!(
        fixture["unknown"],
        json!({"code":"no_coverage","message":"unknown model \"unknown-model\" under provider \"openai\": the provider exists, so check the model id — upstream ids often carry a version suffix"})
    );
}

#[test]
fn row_validation_rejects_invalid_inventory() {
    assert!(parse_rows(&["not JSON"]).is_err());
    let rows = json!([source_row("openai", "gpt-transcribe")]);
    for (field, value) in [
        ("family", json!("unknown")),
        ("kind", json!("synthesize")),
        ("rate_keys", json!([])),
    ] {
        let mut invalid = rows.clone();
        invalid[0][field] = value;
        assert!(
            parse_rows(&[&invalid.to_string()]).is_err(),
            "accepted {field}"
        );
    }
    let mut duplicate = rows.clone();
    duplicate.as_array_mut().unwrap().push(rows[0].clone());
    assert!(parse_rows(&[&duplicate.to_string()]).is_err());
    assert_eq!(
        parse_rows(&[&rows.to_string(), &rows.to_string()]).unwrap_err(),
        "duplicate kind, provider and model"
    );
    for path in [
        "https://elsewhere/path",
        "/absolute",
        "//elsewhere",
        "a//b",
        "..",
        "a/../b",
        "a?b",
        "a#b",
        "%2e%2e",
        "a\\b",
    ] {
        let mut invalid = rows.clone();
        invalid[0]["path"] = json!(path);
        assert!(
            parse_rows(&[&invalid.to_string()]).is_err(),
            "accepted path {path}"
        );
    }
    let mut distinct = json!([
        source_row("openai", "gpt-transcribe"),
        source_row("google", "gemini-4-hydrogen")
    ]);
    distinct[1]["model"] = rows[0]["model"].clone();
    assert!(parse_rows(&[&distinct.to_string()]).is_ok());
}

#[test]
fn url_preserves_prefix_and_ignores_only_trailing_slashes() {
    let rows = compiled_rows().unwrap();
    for (provider, model, suffix) in [
        ("openai", "gpt-transcribe", "audio/transcriptions"),
        (
            "google",
            "gemini-4-hydrogen",
            "models/gemini-4-hydrogen:generateContent",
        ),
        ("google", "gemini-3.5-transcribe", "interactions"),
    ] {
        let row = selected(&rows, provider, model);
        for (base, expected_prefix) in [
            ("http://127.0.0.1:1234", ""),
            ("http://127.0.0.1:1234/", ""),
            ("http://127.0.0.1:1234/prefix/v1", "/prefix/v1"),
            ("http://127.0.0.1:1234/prefix/v1/", "/prefix/v1"),
        ] {
            assert_eq!(
                request_url(base, row),
                format!("http://127.0.0.1:1234{expected_prefix}/{suffix}")
            );
            let root = EngineRow {
                path: String::new(),
                ..row.clone()
            };
            assert_eq!(
                request_url(base, &root),
                format!("http://127.0.0.1:1234{expected_prefix}/")
            );
        }
    }
}

#[test]
fn row_validation_accepts_only_supported_family_kind_pairs() {
    for (family, kind) in [
        ("openai", "transcribe"),
        ("openai", "image"),
        ("openai", "stream_transcribe"),
        ("gemini", "transcribe"),
        ("gemini", "synthesize"),
        ("gemini", "image"),
        ("elevenlabs", "synthesize"),
        ("rime", "synthesize"),
        ("murf", "synthesize"),
        ("gemini_interactions", "video"),
        ("gemini_interactions", "transcribe"),
        ("speechmatics", "transcribe"),
        ("revai", "transcribe"),
        ("deepgram", "transcribe"),
        ("assemblyai", "transcribe"),
    ] {
        let mut row = source_row("openai", "gpt-transcribe");
        row["family"] = json!(family);
        row["kind"] = json!(kind);
        assert!(
            parse_rows(&[&json!([row]).to_string()]).is_ok(),
            "rejected {family}/{kind}"
        );
    }
    for (family, kind) in [
        ("elevenlabs", "image"),
        ("openai", "video"),
        ("openai", "realtime"),
    ] {
        let mut row = source_row("openai", "gpt-transcribe");
        row["family"] = json!(family);
        row["kind"] = json!(kind);
        assert_eq!(
            parse_rows(&[&json!([row]).to_string()]).unwrap_err(),
            "family has no request shape for kind"
        );
    }
}

#[tokio::test]
async fn new_families_use_relative_urls_and_adapters_pass_duration_through() {
    for (family, kind, path) in [
        ("elevenlabs", "synthesize", "text-to-speech"),
        ("gemini_interactions", "video", "interactions"),
        ("rime", "synthesize", ""),
        ("murf", "synthesize", "speech/stream"),
    ] {
        let mut source = source_row("openai", "gpt-transcribe");
        source["family"] = json!(family);
        source["kind"] = json!(kind);
        source["path"] = json!(path);
        let row = parse_rows(&[&json!([source]).to_string()])
            .unwrap()
            .remove(0);
        for base in ["http://127.0.0.1/prefix", "http://127.0.0.1/prefix/"] {
            assert_eq!(
                request_url(base, &row),
                format!("http://127.0.0.1/prefix/{path}")
            );
        }
        let adapter = row.adapter(Duration::from_millis(1));
        let mut request = crate::openai::tests::request("http://127.0.0.1", "gpt-transcribe", &[]);
        request.decoded_duration_ms = 1234;
        assert_eq!(adapter.decoded_duration_ms(&request).await.unwrap(), 1234);
    }
}

#[test]
fn rime_and_murf_rows_require_their_documented_billing_units() {
    let rows = compiled_rows().unwrap();
    for (provider, model, family, rate) in [
        ("rime", "coda", Family::Rime, "rate.output_audio.per_second"),
        (
            "murf",
            "falcon-2.1",
            Family::Murf,
            "rate.input.per_character",
        ),
    ] {
        let row = selected(&rows, provider, model);
        assert_eq!(row.engine.kind, Kind::Synthesize);
        assert_eq!(row.family, family);
        assert_eq!(row.rate_keys, [rate]);
        assert_eq!(row.engine.formats, ["audio/wav"]);
        assert_eq!(row.engine.voices.as_ref().unwrap().len(), 1);
        assert!(row.engine.languages.as_ref().unwrap().len() > 1);
    }
}

fn same_key(row: &EngineRow, pinned: &Value) -> bool {
    row.engine.provider == pinned["provider"] && row.engine.model == pinned["model"]
}

fn assert_batch_coverage(rows: &[EngineRow], seed: &Value, batch: &Value) {
    // The catalog fixture predates these families and does not attest that
    // Fusiform serves their prices. Their protocol tests pin the row facts.
    for row in rows
        .iter()
        .filter(|row| {
            !matches!(
                row.family,
                Family::Fal
                    | Family::Replicate
                    | Family::Speechmatics
                    | Family::Revai
                    | Family::Deepgram
                    | Family::Assemblyai
                    | Family::Rime
                    | Family::Murf
                    | Family::FishAudio
                    | Family::Inworld
                    | Family::Bfl
                    | Family::Recraft
                    | Family::Ideogram
                    | Family::Bria
                    | Family::Runway
                    | Family::Ltx
            )
        })
        .filter(|row| !matches!(row.engine.kind, Kind::StreamTranscribe | Kind::Realtime))
    {
        if seed["engines"]
            .as_array()
            .unwrap()
            .iter()
            .any(|pinned| same_key(row, pinned))
        {
            continue;
        }
        assert_eq!(
            batch["engines"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|pinned| same_key(row, pinned))
                .count(),
            1,
            "non-seed row must have exactly one batch fixture entry: {}/{}",
            row.engine.provider,
            row.engine.model,
        );
    }
}

#[test]
fn live_transcription_row_pins_only_documented_facts() {
    let rows = compiled_rows().unwrap();
    assert!(rows
        .iter()
        .all(|row| row.engine.model != "gemini-3.5-transcribe-live"));
    let live: Vec<_> = rows
        .iter()
        .filter(|row| row.engine.model == "gpt-live-transcribe")
        .collect();
    let [row] = live.as_slice() else {
        panic!("expected one live transcription row")
    };
    assert_eq!(row.engine.kind, Kind::StreamTranscribe);
    assert_eq!(row.engine.provider, "openai");
    assert_eq!(row.family, Family::Openai);
    assert!(!row.engine.local);
    assert_eq!(row.rate_keys, ["rate.input_audio.per_second"]);
    // OpenAI items 3 and 5 of realtime/VENDOR.md document PCM and the 60-minute session cap,
    // but no total input-byte allowance, exhaustive language list or numeric bias limit.
    assert_eq!(row.engine.formats, ["audio/L16;rate=24000;channels=1"]);
    assert_eq!(
        row.engine.latency_class,
        cortexkit_role_media::describe::LatencyClass::Realtime
    );
    assert_eq!(row.engine.max_duration_ms, Some(3_600_000));
    assert_eq!(row.engine.max_input_bytes, None);
    assert_eq!(row.engine.languages, None);
    assert_eq!(row.engine.bias_limit, None);
    assert_eq!(row.path, "realtime");
    let duplicate = serde_json::to_string(&vec![(*row).clone(), (*row).clone()]).unwrap();
    assert_eq!(
        parse_rows(&[&duplicate]).unwrap_err(),
        "duplicate kind, provider and model"
    );
}

#[test]
fn compiled_batch_rows_match_pinned_catalog_and_request_urls() {
    let batch: Value = serde_json::from_str(BATCH1).unwrap();
    let seed: Value = serde_json::from_str(SEED).unwrap();
    assert_eq!(
        batch["source"],
        json!({"command":"ck models get", "read_on":"2026-11-11"})
    );
    let rows = compiled_rows().unwrap();
    for pinned in batch["engines"].as_array().unwrap() {
        for row in rows.iter().filter(|row| same_key(row, pinned)) {
            assert_eq!(json!(row.rate_keys), pinned["rate_keys"]);
            assert_eq!(
                request_url(pinned["wire_api"].as_str().unwrap(), row),
                pinned["url"]
            );
            let family = match row.family {
                Family::Openai => "openai.images",
                Family::Gemini => "google.generate_content",
                Family::Elevenlabs => "elevenlabs.text_to_speech",
                Family::GeminiInteractions => "google.interactions",
                Family::GeminiLive => "google.interactions",
                Family::OpenaiLive => panic!("the pinned catalog fixture predates GPT-Live"),
                Family::Fal => "fal.queue",
                Family::Replicate
                | Family::Speechmatics
                | Family::Revai
                | Family::Deepgram
                | Family::Assemblyai
                | Family::Rime
                | Family::Murf
                | Family::FishAudio
                | Family::Inworld
                | Family::Bfl
                | Family::Recraft
                | Family::Ideogram
                | Family::Bria
                | Family::Runway
                | Family::Ltx => {
                    panic!("the pinned catalog fixture predates these providers")
                }
            };
            assert_eq!(family, pinned["wire_family"]);
        }
    }
    assert_batch_coverage(&rows, &seed, &batch);
}

/// The batch fixture lists engines that must ship. Tests across the workspace
/// skip a fixture entry with no compiled row, so a missing row would leave
/// them passing without checking anything; this test fails instead.
#[test]
fn every_pinned_batch_engine_has_exactly_one_compiled_row() {
    let batch: Value = serde_json::from_str(BATCH1).unwrap();
    let rows = compiled_rows().unwrap();
    for pinned in batch["engines"].as_array().unwrap() {
        assert_eq!(
            rows.iter().filter(|row| same_key(row, pinned)).count(),
            1,
            "pinned engine has no compiled row: {}/{}",
            pinned["provider"],
            pinned["model"],
        );
    }
}

#[test]
#[should_panic(expected = "non-seed row must have exactly one batch fixture entry")]
fn reverse_check_rejects_unpinned_compiled_row() {
    let mut rows = compiled_rows().unwrap();
    rows[0].engine.model = "misspelled-model".into();
    assert_batch_coverage(
        &rows,
        &serde_json::from_str(SEED).unwrap(),
        &serde_json::from_str(BATCH1).unwrap(),
    );
}

#[test]
#[should_panic(expected = "non-seed row must have exactly one batch fixture entry")]
fn reverse_check_rejects_duplicate_batch_fixture_entries() {
    let mut batch: Value = serde_json::from_str(BATCH1).unwrap();
    let pinned = batch["engines"][0].clone();
    let mut row = compiled_rows().unwrap().remove(0);
    row.engine.provider = pinned["provider"].as_str().unwrap().into();
    row.engine.model = pinned["model"].as_str().unwrap().into();
    batch["engines"].as_array_mut().unwrap().push(pinned);
    assert_batch_coverage(&[row], &serde_json::from_str(SEED).unwrap(), &batch);
}
#[test]
fn compiled_live_call_rows_are_gemini_live_and_gpt_live_only() {
    let mut calls: Vec<_> = compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| row.engine.kind == Kind::Realtime)
        .map(|row| format!("{}/{}", row.engine.provider, row.engine.model))
        .collect();
    calls.sort();
    assert_eq!(
        calls,
        [
            "google/gemini-live-1",
            "google/gemini-live-duplex-1",
            "openai/gpt-live-1.2"
        ]
    );
}

#[test]
fn duplex_row_shares_the_live_adapter_and_names_every_rate_it_is_billed_by() {
    let rows = parse_rows(&[GEMINI_LIVE_ROWS]).unwrap();
    let [live_1, duplex] = rows.as_slice() else {
        panic!("expected a Live 1 and a Duplex row")
    };
    assert_eq!(
        duplex.key(),
        (
            Kind::Realtime,
            "google".into(),
            "gemini-live-duplex-1".into()
        )
    );
    assert_eq!(duplex.family, live_1.family);
    assert_eq!(duplex.path, live_1.path);
    assert_eq!(
        duplex.rate_keys,
        [
            "rate.input_audio.per_second",
            "rate.input_video.per_second",
            "rate.input",
            "rate.cache_read",
            "rate.output",
            "rate.reasoning"
        ]
    );
    // The recorded test calls show no session limit for this model.
    assert_eq!(duplex.engine.max_duration_ms, None);
    assert!(duplex.gemini_live_adapter(Duration::from_secs(1)).is_some());
    assert!(duplex.openai_live_adapter(Duration::from_secs(1)).is_none());

    let mut unknown = serde_json::to_value(duplex).unwrap();
    unknown["model"] = json!("gemini-live-invented");
    assert!(parse_rows(&[&json!([unknown]).to_string()]).is_err());
}

#[test]
fn live_1_row_uses_its_own_adapter_and_names_every_rate_it_is_billed_by() {
    let rows = parse_rows(&[GEMINI_LIVE_ROWS]).unwrap();
    let row = &rows[0];
    assert_eq!(
        row.key(),
        (Kind::Realtime, "google".into(), "gemini-live-1".into())
    );
    assert_eq!(row.family, Family::GeminiLive);
    assert!(!row.engine.local);
    assert_eq!(
        row.rate_keys,
        [
            "rate.input",
            "rate.input_audio",
            "rate.input_video",
            "rate.cache_read",
            "rate.cached_input_audio",
            "rate.cached_input_video",
            "rate.output",
            "rate.output_audio",
            "rate.reasoning"
        ]
    );
    assert_eq!(
        request_url(seed_wire_api("google").unwrap(), row),
        "https://generativelanguage.googleapis.com/v1beta/interactions"
    );
    assert!(row.gemini_live_adapter(Duration::from_secs(1)).is_some());
    assert!(row.openai_live_adapter(Duration::from_secs(1)).is_none());

    for (field, invalid) in [("provider", json!("openai")), ("local", json!(true))] {
        let mut row = serde_json::to_value(row).unwrap();
        row[field] = invalid;
        assert!(parse_rows(&[&json!([row]).to_string()]).is_err());
    }
}

#[test]
fn gpt_live_row_is_a_remote_openai_session() {
    let rows = parse_rows(&[OPENAI_LIVE_ROWS]).unwrap();
    let [row] = rows.as_slice() else {
        panic!("expected one GPT-Live row")
    };
    assert_eq!(
        row.key(),
        (Kind::Realtime, "openai".into(), "gpt-live-1.2".into())
    );
    assert_eq!(row.family, Family::OpenaiLive);
    assert_eq!(serde_json::to_value(row).unwrap()["family"], "openai_live");
    assert!(!row.engine.local);
    assert_eq!(
        row.rate_keys,
        ["rate.input_audio.per_second", "rate.input_video.per_second"]
    );
    assert_eq!(row.path, "live/sessions");
    assert_eq!(
        request_url(seed_wire_api("openai").unwrap(), row),
        "https://api.openai.com/v1/live/sessions"
    );
    // The Gemini path must never pick it up.
    assert!(row.openai_live_adapter(Duration::from_secs(1)).is_some());
    assert!(row.gemini_live_adapter(Duration::from_secs(1)).is_none());

    let compiled = compiled_rows().unwrap();
    assert_eq!(
        compiled
            .iter()
            .filter(|row| row.family == Family::OpenaiLive)
            .map(EngineRow::key)
            .collect::<Vec<_>>(),
        [row.key()]
    );

    for (field, invalid) in [
        ("provider", json!("openai-platform")),
        ("model", json!("gpt-realtime-2.1")),
        ("path", json!("realtime/client_secrets")),
        ("local", json!(true)),
        ("kind", json!("transcribe")),
    ] {
        let mut row = serde_json::to_value(row).unwrap();
        row[field] = invalid.clone();
        assert!(
            parse_rows(&[&json!([row]).to_string()]).is_err(),
            "accepted {field} {invalid}"
        );
    }
}

fn media_file(kind: &str) -> &'static [u8] {
    // One second of a 440 Hz tone each, made with ffmpeg; the clip also has pictures.
    match kind {
        "audio/wav" | "audio/x-wav" => {
            include_bytes!("../../tests/fixtures/media/tone.wav")
        }
        "audio/aiff" => include_bytes!("../../tests/fixtures/media/tone.aiff"),
        "audio/mpeg" | "audio/mp3" => include_bytes!("../../tests/fixtures/media/tone.mp3"),
        "audio/mp4" | "audio/m4a" => include_bytes!("../../tests/fixtures/media/tone.m4a"),
        "video/mp4" => include_bytes!("../../tests/fixtures/media/clip.mp4"),
        "audio/aac" => include_bytes!("../../tests/fixtures/media/tone.aac"),
        "audio/flac" => include_bytes!("../../tests/fixtures/media/tone.flac"),
        "audio/ogg" | "audio/opus" => include_bytes!("../../tests/fixtures/media/tone.ogg"),
        "audio/webm" => include_bytes!("../../tests/fixtures/media/tone.webm"),
        // Little-endian samples at 8 kHz.
        "audio/l16" => include_bytes!("../../tests/fixtures/media/tone.pcm"),
        _ => panic!("add a small real file for the declared type {kind}"),
    }
}

/// Routing leaves out an engine that doesn't name a limit when an app says how long and
/// how large its recording is, and apps always do. Deepgram names no longest recording,
/// only ten minutes of work for one, so its limit is ours.
#[test]
fn every_transcription_row_names_its_longest_and_largest_recording() {
    for row in compiled_rows().unwrap() {
        if row.engine.kind == Kind::Transcribe {
            let name = &row.engine.model;
            assert!(row.engine.max_duration_ms.is_some(), "{name}");
            assert!(row.engine.max_input_bytes.is_some(), "{name}");
        }
    }
}

#[test]
fn every_audio_type_that_a_transcription_row_declares_can_be_measured() {
    let mut measured = BTreeSet::new();
    for row in compiled_rows().unwrap() {
        if !matches!(row.engine.kind, Kind::Transcribe | Kind::StreamTranscribe) {
            continue;
        }
        for mime in &row.engine.formats {
            let (bytes, mime) = if mime.contains("rate=24000") {
                (vec![0; 48_000], mime.clone())
            } else if mime == "audio/l16" {
                (
                    media_file(mime).to_vec(),
                    format!("{mime};rate=8000;channels=1"),
                )
            } else {
                (media_file(mime).to_vec(), mime.clone())
            };
            let duration = colliculus_core::jobs::audio_duration_ms(bytes, &mime);
            // Lossy codecs add some padding around the second of sound.
            assert!(
                duration.is_some_and(|ms| (950..=1_100).contains(&ms)),
                "{} declares {mime}, which measures {duration:?}",
                row.engine.model
            );
            measured.insert(mime);
        }
    }
    assert!(measured.contains("audio/webm") && measured.contains("audio/ogg"));
}

#[test]
fn a_browser_recording_without_a_total_is_measured_and_a_broken_file_is_not() {
    let duration = |bytes: &[u8]| {
        colliculus_core::jobs::audio_duration_ms(bytes.to_vec(), "audio/webm;codecs=opus")
    };
    assert!(duration(RECORDED).is_some_and(|ms| (950..=1_100).contains(&ms)));
    // The unit of all times in the file, in nanoseconds. With zero, the container
    // reader panics.
    let mut broken = RECORDED.to_vec();
    let unit = broken
        .windows(7)
        .position(|bytes| bytes == [0x2a, 0xd7, 0xb1, 0x83, 0x0f, 0x42, 0x40])
        .unwrap();
    broken[unit + 4..unit + 7].fill(0);
    assert_eq!(duration(&broken), None);
    assert_eq!(duration(&RECORDED[..40]), None);
}

/// A recording as a browser makes it: no total, and 20 ms in each block.
const RECORDED: &[u8] = include_bytes!("../../tests/fixtures/media/tone-recorded.webm");

#[test]
fn a_browser_recording_that_was_cut_off_counts_what_came_before() {
    let duration = |end: usize| {
        colliculus_core::jobs::audio_duration_ms(RECORDED[..end].to_vec(), "audio/webm")
    };
    let whole = duration(RECORDED.len()).unwrap();
    // The last block takes 89 bytes, with a header of two. The one before it takes 49.
    let last = RECORDED.len() - 89;
    for end in [RECORDED.len() - 1, last + 10, last + 1, last] {
        assert_eq!(duration(end), Some(whole - 20));
    }
    for end in [last - 1, last - 30] {
        assert_eq!(duration(end), Some(whole - 40));
    }
}

#[test]
fn zeros_after_a_recording_and_texts_before_it_do_not_change_its_length() {
    let duration = |file: Vec<u8>| colliculus_core::jobs::audio_duration_ms(file, "audio/mpeg");
    for file in [
        media_file("audio/mp4"),
        media_file("video/mp4"),
        FRAGMENTED,
        media_file("audio/webm"),
        RECORDED,
    ] {
        let whole = duration(file.to_vec());
        assert!(whole.is_some());
        for zeros in [1, 7, 8, 100] {
            assert_eq!(duration([file, &vec![0; zeros]].concat()), whole);
        }
    }
    // A tag of 200 bytes, seven bits in each byte of its size. The picture in it says
    // that it takes 256 MiB.
    let mut tag = b"ID3\x04\0\0\0\0\x01\x48APIC\x7f\x7f\x7f\x7f".to_vec();
    tag.resize(210, 0);
    for mime in ["audio/mpeg", "audio/aac", "audio/flac", "audio/wav"] {
        let file = media_file(mime);
        let whole = duration(file.to_vec());
        assert!(whole.is_some());
        assert_eq!(duration([&tag[..], file].concat()), whole);
        assert_eq!(duration([&tag[..], &tag, file].concat()), whole);
    }
}

#[test]
fn a_flac_is_measured_without_its_texts_and_pictures() {
    let duration =
        |file: &[u8]| colliculus_core::jobs::audio_duration_ms(file.to_vec(), "audio/flac");
    // The marker and the first block, which describes the sound.
    let (start, rest) = media_file("audio/flac").split_at(42);
    let whole = duration(&[start, rest].concat());
    assert!(whole.is_some());
    // A text and a picture that would take 4 GiB each.
    let text = b"\x04\0\0\x0c\0\0\0\0\x01\0\0\0\xff\xff\xff\xff";
    let picture = b"\x06\0\0\x08\0\0\0\x03\xff\xff\xff\xff";
    let file = [start, text, picture, rest].concat();
    assert_eq!(duration(&file), whole);
    // Without the total, the packets are added up. It takes the last 36 bits before
    // the checksum of 16 bytes.
    let mut start = start.to_vec();
    start[21] &= 0xf0;
    start[22..26].fill(0);
    assert_eq!(duration(&[&start[..], rest].concat()), whole);
    // A block that is longer than the file.
    let block = b"\x01\xff\xff\xff".as_slice();
    assert_eq!(duration(&[&start[..], block, rest].concat()), None);
}

/// Written as it was made, in parts: the header has a length of zero.
const FRAGMENTED: &[u8] = include_bytes!("../../tests/fixtures/media/tone-fragmented.m4a");

#[test]
fn a_recording_in_parts_is_measured_without_decoding_it() {
    let mut undecodable = FRAGMENTED.to_vec();
    let mut at = 0;
    let mut parts = 0;
    while at < undecodable.len() {
        let length = u32::from_be_bytes(undecodable[at..at + 4].try_into().unwrap()) as usize;
        if undecodable[at + 4..at + 8] == *b"mdat" {
            // AAC data that begins with an element the decoder refuses.
            undecodable[at + 8..at + length].fill(0b0100_0000);
            parts += 1;
        }
        at += length;
    }
    assert_eq!(parts, 3);
    for file in [FRAGMENTED.to_vec(), undecodable] {
        // 44 packets of 1,024 samples at 44,100 Hz and a shorter one.
        assert_eq!(
            colliculus_core::jobs::audio_duration_ms(file, "audio/mp4"),
            Some(1_023)
        );
    }
}

#[test]
fn a_recording_in_parts_whose_samples_are_empty_has_no_length() {
    let content = |name: &[u8]| {
        let name_at = FRAGMENTED.windows(4).position(|bytes| bytes == name);
        name_at.unwrap() + 4
    };
    let (defaults, run) = (content(b"tfhd"), content(b"trun"));
    for samples in [3, u32::MAX] {
        let mut file = FRAGMENTED.to_vec();
        // The first part lists no samples, only how many there are. Each one has the
        // length and the size that its header states. The size is now zero.
        file[run + 1..run + 4].copy_from_slice(&[0, 0, 1]);
        file[run + 4..run + 8].copy_from_slice(&samples.to_be_bytes());
        file[defaults + 12..defaults + 16].fill(0);
        assert_eq!(
            colliculus_core::jobs::audio_duration_ms(file, "audio/mp4"),
            None
        );
    }
}

#[test]
fn every_sample_file_passes_the_checks_whatever_its_declared_type() {
    let types = [
        "audio/wav",
        "audio/aiff",
        "audio/mpeg",
        "audio/mp4",
        "video/mp4",
        "audio/aac",
        "audio/flac",
        "audio/ogg",
        "audio/webm",
    ];
    for file in types
        .map(media_file)
        .into_iter()
        .chain([FRAGMENTED, RECORDED])
    {
        let duration = colliculus_core::jobs::audio_duration_ms(file.to_vec(), "audio/mpeg");
        assert!(
            duration.is_some_and(|ms| (950..=1_100).contains(&ms)),
            "{duration:?} for a file that begins with {:?}",
            &file[..8]
        );
    }
}

#[test]
fn an_ogg_file_of_several_recordings_is_measured_whole_or_not_at_all() {
    let one = media_file("audio/ogg");
    let duration =
        |file: Vec<u8>| colliculus_core::jobs::audio_duration_ms(file, "audio/ogg;codecs=opus");
    let length = duration(one.to_vec()).unwrap();
    assert_eq!(duration(one.repeat(3)), Some(length * 3));
    // A second recording that can't be read: its first page is damaged.
    let mut damaged = one[..47].to_vec();
    damaged[40] ^= 1;
    assert_eq!(duration([one, &damaged].concat()), None);
}

/// Keeps the input that reaches the adapter.
#[derive(Default)]
struct Recorder(std::sync::Mutex<Vec<JobInput>>);

#[async_trait]
impl Engine for Recorder {
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.0.lock().unwrap().push(request.request.input);
        Ok(EngineReport::new(
            Err(crate::engine::common::failure(
                crate::engine::ClassifiedOutcome::Unavailable,
                None,
                None,
                "",
            )),
            None,
            None,
            0,
        ))
    }
}

#[tokio::test]
async fn an_adapter_sees_media_types_as_its_row_spells_them() {
    async fn dispatched(formats: &[&str], input: Value) -> Value {
        let recorder = Arc::new(Recorder::default());
        let engine = Dispatched {
            formats: formats.iter().map(|format| (*format).into()).collect(),
            reference_formats: vec!["image/png".into()],
            clip_seconds: None,
            adapter: recorder.clone(),
        };
        let mut request = crate::openai::tests::request("http://127.0.0.1", "gpt-transcribe", &[]);
        request.request.input = serde_json::from_value(input).unwrap();
        engine
            .run_with_cancel(request, &CancelSlot::default())
            .await
            .unwrap();
        let seen = recorder.0.lock().unwrap().pop().unwrap();
        serde_json::to_value(seen).unwrap()
    }
    let media = |mime: &str| {
        let mut media =
            serde_json::to_value(crate::engine::common::inline_media("audio/wav", b"abc")).unwrap();
        media["mime"] = json!(mime);
        media
    };
    for (row, sent, seen) in [
        ("audio/wav", "Audio/WAV", "audio/wav"),
        ("audio/webm", "audio/webm;codecs=opus", "audio/webm"),
        (
            "audio/l16",
            "AUDIO/L16; Rate=16000; channels=\"1\"",
            "audio/l16;rate=16000;channels=1",
        ),
        // Not a type of this row: the adapter refuses it as it came.
        ("audio/wav", "Audio/Midi", "Audio/Midi"),
    ] {
        let input = dispatched(&["audio/flac", row], json!({"audio": media(sent)})).await;
        assert_eq!(input["audio"]["mime"], seen);
    }
    let speech = json!({"text":"hello", "voice":"astra", "format":"Audio/WAV"});
    let input = dispatched(&["audio/wav"], speech).await;
    assert_eq!(input["format"], "audio/wav");
    let image = json!({"prompt":"a fox", "format":"IMAGE/JPEG", "references":[media("Image/PNG")]});
    let input = dispatched(&["image/jpeg"], image).await;
    assert_eq!(input["format"], "image/jpeg");
    assert_eq!(input["references"][0]["mime"], "image/png");
}

/// Every attempt asks this before it sends anything, also for an image or a video.
#[tokio::test]
async fn every_row_can_say_how_long_a_job_without_a_recording_plays() {
    let mut request = crate::openai::tests::request("https://example.com", "gpt-transcribe", &[]);
    request.decoded_duration_ms = 0;
    for row in compiled_rows().unwrap() {
        let measured = row
            .adapter(Duration::from_secs(5))
            .decoded_duration_ms(&request)
            .await;
        assert_eq!(measured.ok(), Some(0), "{:?}", row.key());
    }
}

#[tokio::test]
async fn a_type_in_another_spelling_reaches_the_vendor_from_the_compiled_rows() {
    use wiremock::{matchers::any, Mock, MockServer, ResponseTemplate};
    for (mime, seen) in [
        ("Audio/WAV", "audio/wav"),
        (
            "audio/L16; rate=16000; channels=1",
            "audio/l16;rate=16000;channels=1",
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(400))
            .expect(1)
            .mount(&server)
            .await;
        let mut request =
            crate::openai::tests::request(&server.uri(), "gemini-3.5-transcribe", &[]);
        let JobInput::Transcribe(input) = &mut request.request.input else {
            unreachable!()
        };
        input.audio.mime = mime.into();
        let rows = compiled_rows().unwrap();
        selected(&rows, "google", "gemini-3.5-transcribe")
            .adapter(Duration::from_secs(5))
            .run(request)
            .await
            .unwrap();
        let sent = &server.received_requests().await.unwrap()[0];
        let body: Value = serde_json::from_slice(&sent.body).unwrap();
        assert_eq!(body["input"][0]["mime_type"], seen);
    }
}

#[tokio::test]
async fn a_clip_length_that_a_model_does_not_make_is_refused_before_anything_is_sent() {
    let rows = compiled_rows().unwrap();
    let mut clips = BTreeMap::new();
    for row in rows.iter().filter(|row| row.engine.kind == Kind::Video) {
        let lengths = row.clip_seconds().unwrap();
        let adapter = row.adapter(Duration::from_secs(1));
        for duration in (0..=lengths.last().unwrap() + 2).filter(|s| !lengths.contains(s)) {
            let mut request =
                crate::openai::tests::request("https://vendor.invalid", "gpt-transcribe", &[]);
            request.request.input = JobInput::Video(cortexkit_role_media::jobs::VideoInput::new(
                "a fern".into(),
                duration,
            ));
            let refusal = adapter.run(request).await.unwrap_err();
            assert_eq!(refusal.code, "invalid_request");
            assert_eq!(refusal.detail.members["field"], "input.duration_s");
        }
        let name = if row.engine.provider == "fal" {
            row.engine.model.as_str()
        } else {
            row.engine.provider.as_str()
        };
        assert!(clips.insert(name, lengths).is_none());
    }
    assert_eq!(
        clips,
        BTreeMap::from([
            (
                "fal-ai/kling-video/v3/pro/image-to-video",
                (3..=15).collect()
            ),
            (
                "fal-ai/kling-video/v3/pro/text-to-video",
                (3..=15).collect()
            ),
            ("google", (3..=15).collect()),
            ("ltx", vec![6, 8, 10]),
            ("replicate", (5..=7).collect()),
            ("runway", (2..=10).collect()),
        ])
    );
}

#[test]
fn only_jobs_that_a_provider_is_asked_about_set_their_own_time_limit() {
    let mut limits = vec![];
    for row in compiled_rows().unwrap() {
        let input = match row.engine.kind {
            Kind::Transcribe => None,
            Kind::Synthesize => Some(json!({"text":"hello", "voice":"a", "format":"audio/wav"})),
            Kind::Image => Some(json!({"prompt":"a fern"})),
            Kind::Video => Some(json!({"prompt":"a fern", "duration_s":6})),
            _ => continue,
        };
        // An hour of sound, unless the input is replaced.
        let mut request =
            crate::openai::tests::request("https://vendor.invalid", "gpt-transcribe", &[]);
        request.decoded_duration_ms = 60 * 60 * 1000;
        if let Some(input) = input {
            request.request.input = serde_json::from_value(input).unwrap();
        }
        if let Some(limit) = row.adapter(Duration::from_secs(1)).time_limit(&request) {
            limits.push(format!(
                "{} {} {}",
                row.engine.provider,
                row.engine.kind.as_str(),
                limit.as_secs() / 60
            ));
        }
    }
    limits.sort();
    assert_eq!(
        limits,
        [
            "assemblyai transcribe 30",
            "bfl image 10",
            "bria image 10",
            "fal image 10",
            "fal video 30",
            "fal video 30",
            "google video 30",
            "ideogram image 10",
            "ltx video 30",
            "replicate video 30",
            "revai transcribe 30",
            "runway video 30",
            "speechmatics transcribe 30",
        ]
    );
}
