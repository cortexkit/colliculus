use super::*;
use serde_json::{json, Value};

// Seed values and catalog.get negative answers from fusiform at
// 6ee693a6b093b0d488cfb06ec2ca3bf57bbe4925 (fusiform-protocol 0.55.0).
// The unknown-model ERROR envelope is code and message, as emitted by
// fusiform-module/src/route.rs (RouteError) and src/lib.rs (HandlerOutcome::Error).
const SEED: &str = include_str!("seed-fixture.json");

#[test]
fn compiled_rows_match_seed_bases_rate_keys_and_endpoints() {
    let fixture: Value = serde_json::from_str(SEED).unwrap();
    let rows = compiled_rows().unwrap();
    assert_eq!(rows.len(), 2);
    for (row, pinned) in rows.iter().zip(fixture["engines"].as_array().unwrap()) {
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
    assert!(parse_rows("not JSON").is_err());
    let rows: Value = serde_json::from_str(COMPILED_ROWS).unwrap();
    for (field, value) in [
        ("family", json!("unknown")),
        ("kind", json!("synthesize")),
        ("rate_keys", json!([])),
    ] {
        let mut invalid = rows.clone();
        invalid[0][field] = value;
        assert!(
            parse_rows(&invalid.to_string()).is_err(),
            "accepted {field}"
        );
    }
    let mut duplicate = rows.clone();
    duplicate.as_array_mut().unwrap().push(rows[0].clone());
    assert!(parse_rows(&duplicate.to_string()).is_err());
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
            parse_rows(&invalid.to_string()).is_err(),
            "accepted path {path}"
        );
    }
    let mut unsupported = rows.clone();
    unsupported[1]["kind"] = json!("image");
    assert!(parse_rows(&unsupported.to_string()).is_err());
    let mut distinct = rows.clone();
    distinct[1]["model"] = rows[0]["model"].clone();
    assert!(parse_rows(&distinct.to_string()).is_ok());
}

#[test]
fn url_preserves_prefix_and_ignores_only_trailing_slashes() {
    for row in compiled_rows().unwrap() {
        let suffix = if row.family == Family::Openai {
            "audio/transcriptions"
        } else {
            "models/gemini-3.8-flash:generateContent"
        };
        for (base, expected_prefix) in [
            ("http://127.0.0.1:1234", ""),
            ("http://127.0.0.1:1234/", ""),
            ("http://127.0.0.1:1234/prefix/v1", "/prefix/v1"),
            ("http://127.0.0.1:1234/prefix/v1/", "/prefix/v1"),
        ] {
            assert_eq!(
                request_url(base, &row),
                format!("http://127.0.0.1:1234{expected_prefix}/{suffix}")
            );
        }
    }
}
