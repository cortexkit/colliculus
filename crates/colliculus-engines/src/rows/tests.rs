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
    assert_eq!(rows[0].key(), ("openai".into(), "gpt-transcribe".into()));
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
        "duplicate provider and model"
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
        source_row("google", "gemini-3.8-flash")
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
            "gemini-3.8-flash",
            "models/gemini-3.8-flash:generateContent",
        ),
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
        }
    }
}

#[test]
fn row_validation_accepts_only_supported_family_kind_pairs() {
    for (family, kind) in [
        ("openai", "transcribe"),
        ("openai", "image"),
        ("gemini", "transcribe"),
        ("gemini", "synthesize"),
        ("gemini", "image"),
        ("elevenlabs", "synthesize"),
        ("gemini_interactions", "video"),
    ] {
        let mut row = source_row("openai", "gpt-transcribe");
        row["family"] = json!(family);
        row["kind"] = json!(kind);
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

fn same_key(row: &EngineRow, pinned: &Value) -> bool {
    row.engine.provider == pinned["provider"] && row.engine.model == pinned["model"]
}

fn assert_batch_coverage(rows: &[EngineRow], seed: &Value, batch: &Value) {
    for row in rows {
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
