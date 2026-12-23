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
        ("openai", "realtime"),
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
        if kind == "realtime" {
            row["purposes"] = json!(["dictation"]);
        }
        assert!(
            parse_rows(&[&json!([row]).to_string()]).is_ok(),
            "rejected {family}/{kind}"
        );
    }
    for (family, kind) in [("elevenlabs", "image"), ("openai", "video")] {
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
fn live_transcription_rows_are_distinct_and_pin_only_documented_facts() {
    let rows = compiled_rows().unwrap();
    let live: Vec<_> = rows
        .iter()
        .filter(|row| matches!(row.engine.kind, Kind::StreamTranscribe | Kind::Realtime))
        .filter(|row| row.engine.model == "gpt-live-transcribe")
        .collect();
    assert_eq!(
        live.iter().map(|row| row.key()).collect::<BTreeSet<_>>(),
        BTreeSet::from([
            (
                Kind::StreamTranscribe,
                "openai".into(),
                "gpt-live-transcribe".into()
            ),
            (
                Kind::Realtime,
                "openai".into(),
                "gpt-live-transcribe".into()
            ),
        ])
    );
    assert_eq!(live.len(), 2);
    assert!(rows
        .iter()
        .all(|row| row.engine.model != "gemini-3.5-transcribe-live"));
    for row in &live {
        assert_eq!(row.family, Family::Openai);
        assert!(!row.engine.local);
        assert_eq!(row.rate_keys, ["rate.input_audio.per_second"]);
        // VENDOR.md items 6 and 8 document PCM and the 60-minute session cap,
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
        assert_eq!(
            row.path,
            if row.engine.kind == Kind::StreamTranscribe {
                "realtime"
            } else {
                "realtime/client_secrets"
            }
        );
        let duplicate = serde_json::to_string(&vec![(*row).clone(), (*row).clone()]).unwrap();
        assert_eq!(
            parse_rows(&[&duplicate]).unwrap_err(),
            "duplicate kind, provider and model"
        );
    }
    let bases: BTreeMap<EngineKey, String> = live
        .iter()
        .enumerate()
        .map(|(index, row)| (row.key(), format!("http://127.0.0.1/kind-{index}")))
        .collect();
    assert_eq!(bases.len(), 2);
    for (index, row) in live.iter().enumerate() {
        assert_eq!(
            bases.base(&row.engine.kind, "openai", "gpt-live-transcribe"),
            Some(format!("http://127.0.0.1/kind-{index}"))
        );
    }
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
fn realtime_rows_require_explicit_purposes() {
    let rows = super::compiled_rows().unwrap();
    let row = rows
        .iter()
        .find(|row| row.engine.kind == Kind::Realtime)
        .unwrap();
    assert_eq!(
        row.purposes,
        vec![cortexkit_role_media::realtime::RealtimePurpose::Dictation]
    );
    let mut value = serde_json::to_value(row).unwrap();
    value.as_object_mut().unwrap().remove("purposes");
    assert_eq!(
        super::parse_rows(&[&serde_json::to_string(&vec![value.clone()]).unwrap()]).unwrap_err(),
        "realtime engine has no purposes"
    );
    value["purposes"] = serde_json::json!([]);
    assert!(super::parse_rows(&[&serde_json::to_string(&vec![value]).unwrap()]).is_err());
}

#[test]
fn compiled_voice_front_rows_are_gemini_live_and_gpt_live_only() {
    let mut voice_front: Vec<_> = compiled_rows()
        .unwrap()
        .into_iter()
        .filter(|row| row.purposes.contains(&RealtimePurpose::VoiceFront))
        .map(|row| format!("{}/{}", row.engine.provider, row.engine.model))
        .collect();
    voice_front.sort();
    // `gpt-realtime-2.1` is only the session model of a dictation; no call may
    // be offered on it.
    assert_eq!(
        voice_front,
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
    assert_eq!(duplex.purposes, live_1.purposes);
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
    assert!(duplex.realtime_adapter(Duration::from_secs(1)).is_none());

    let mut unknown = serde_json::to_value(duplex).unwrap();
    unknown["model"] = json!("gemini-live-invented");
    assert!(parse_rows(&[&json!([unknown]).to_string()]).is_err());
}

#[test]
fn live_1_row_uses_its_own_adapter_and_needs_no_transcription_model() {
    let rows = parse_rows(&[GEMINI_LIVE_ROWS]).unwrap();
    let row = &rows[0];
    assert_eq!(
        row.key(),
        (Kind::Realtime, "google".into(), "gemini-live-1".into())
    );
    assert_eq!(row.family, Family::GeminiLive);
    assert_eq!(row.purposes, [RealtimePurpose::VoiceFront]);
    assert!(!row.engine.local);
    assert_eq!(row.transcription_model, None);
    assert_eq!(
        row.rate_keys,
        [
            "rate.input",
            "rate.input_audio",
            "rate.output",
            "rate.output_audio"
        ]
    );
    assert_eq!(
        request_url(seed_wire_api("google").unwrap(), row),
        "https://generativelanguage.googleapis.com/v1beta/interactions"
    );
    assert!(row.realtime_adapter(Duration::from_secs(1)).is_none());
    assert!(row.gemini_live_adapter(Duration::from_secs(1)).is_some());

    for (field, invalid) in [
        ("purposes", json!(["dictation"])),
        ("transcription_model", json!("invented-transcription-model")),
        ("provider", json!("openai")),
        ("local", json!(true)),
    ] {
        let mut row = serde_json::to_value(row).unwrap();
        row[field] = invalid;
        assert!(parse_rows(&[&json!([row]).to_string()]).is_err());
    }
}

#[test]
fn gpt_live_row_is_a_remote_openai_voice_front_session_without_transcription_model() {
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
    assert_eq!(row.purposes, [RealtimePurpose::VoiceFront]);
    assert!(!row.engine.local);
    assert_eq!(row.transcription_model, None);
    assert_eq!(
        row.rate_keys,
        ["rate.input_audio.per_second", "rate.input_video.per_second"]
    );
    assert_eq!(row.path, "live/sessions");
    assert_eq!(
        request_url(seed_wire_api("openai").unwrap(), row),
        "https://api.openai.com/v1/live/sessions"
    );
    // Today's client-secret path and the Gemini path must never pick it up.
    assert!(row.realtime_adapter(Duration::from_secs(1)).is_none());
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
        ("purposes", json!(["dictation"])),
        ("purposes", json!(["voice_front", "dictation"])),
        ("transcription_model", json!("gpt-live-transcribe")),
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

#[test]
fn transcription_model_is_required_exactly_for_voice_front_rows() {
    let rows = super::compiled_rows().unwrap();
    let dictation = rows
        .iter()
        .find(|row| row.engine.kind == Kind::Realtime)
        .unwrap();
    let mut value = serde_json::to_value(dictation).unwrap();
    let parse = |value: &serde_json::Value| {
        super::parse_rows(&[&serde_json::to_string(&vec![value]).unwrap()])
    };
    assert!(parse(&value).is_ok());
    value["transcription_model"] = serde_json::json!("invented-transcription-model");
    assert!(
        parse(&value).is_err(),
        "dictation cannot carry a transcription model"
    );
    value["purposes"] = serde_json::json!(["voice_front"]);
    assert_eq!(
        parse(&value).unwrap()[0].transcription_model.as_deref(),
        Some("invented-transcription-model")
    );
    for model in [
        serde_json::Value::Null,
        serde_json::json!(""),
        serde_json::json!("  "),
    ] {
        value["transcription_model"] = model;
        assert!(
            parse(&value).is_err(),
            "voice front requires a nonempty transcription model"
        );
    }
    value.as_object_mut().unwrap().remove("transcription_model");
    assert!(parse(&value).is_err());
    value["transcription_model"] = serde_json::json!("invented-transcription-model");
    value["kind"] = serde_json::json!("transcribe");
    assert!(
        parse(&value).is_err(),
        "non-realtime rows cannot carry a transcription model"
    );
}
