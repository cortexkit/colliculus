use super::{managed::validate_document, *};
use cortexkit_role_media::errors::RefusalClass;
use serde_json::{json, Value};
use std::fs;
use subc_client_rs::config::{
    ApplyKind, ConfigLayer, ConfigLayerSnapshot, ConfigReviewRequest, ConfigStatus, ConfigView,
    Layer, LayerValue, Schema, ValidationContext,
};

const MODULE: &str = "colliculus";

#[test]
fn removed_settings_are_rejected_like_other_unknown_fields() {
    let unknown = validate_document(&json!({"unknown": {}}), MODULE).unwrap_err();
    assert_eq!(unknown.code, "value_invalid");
    for (key, value) in [
        ("image", json!({"approval":"card"})),
        ("image", json!({})),
        ("image", json!(null)),
        ("usage_reader", json!("reserved:invented-reader")),
        ("context_readers", json!(["reserved:invented-reader"])),
        ("call_voice_openai", json!("marin")),
    ] {
        let document = json!({(key): value});
        let refusal = validate_document(&document, MODULE).unwrap_err();
        assert_eq!(refusal.code, unknown.code);
        assert_eq!(refusal.paths, [format!("/{key}")]);
        assert_eq!(refusal.reasons, unknown.reasons);
        assert!(Config::from_document(&document).is_err());
    }
}

#[test]
fn image_privacy_stays_in_the_schema_without_a_top_level_image_group() {
    let settings = declaration(Path::new("config-home")).schema;
    assert!(settings["properties"].get("image").is_none());
    let privacy = &settings["properties"]["privacy"];
    assert_eq!(
        privacy["properties"]["image"],
        json!({
            "type": "object", "unevaluatedProperties": false, "title": "Images",
            "description": "When unset, cloud engines are allowed and no spelling hints are sent, independent of voice message settings.",
            "required": ["media"], "x-ck-required": false,
            "properties": {
                "media": {
                    "type": "string", "title": "Images",
                    "description": "Choose whether images can use a cloud engine or must stay on your devices.",
                    "oneOf": [
                        {"const": "remote_allowed", "title": "Cloud engines allowed"},
                        {"const": "local_only", "title": "Keep on my devices"},
                    ],
                    "x-ck-required": true, "x-ck-bound": "raise_only", "x-ck-ordering": ["remote_allowed", "local_only"],
                },
            },
        }),
    );
    let defaults = schema::checked().defaults();
    assert!(defaults.get("image").is_none());
    assert!(defaults.pointer("/privacy/image").is_none());
}

#[test]
fn image_tool_privacy_does_not_inherit_the_voice_message_rule_at_any_safety_level() {
    let schema = schema::checked();
    let normalized = schema.normalized();
    let voice = &normalized["properties"]["privacy"]["properties"]["transcribe"]["properties"];
    for level in ["open", "balanced", "careful", "locked"] {
        // The module reads written settings, not the daemon's safety level.
        let document = json!({
            "privacy": {"transcribe": {
                "media": voice["media"]["x-ck-safety"][level]["value"],
                "bias_remote": voice["bias_remote"]["x-ck-safety"][level]["value"],
            }},
        });
        let config = managed::validate_with_schema(&document, MODULE, schema).unwrap();
        assert!(!config.privacy.contains_key(&Kind::Image));
        assert_eq!(
            config.image_tool_privacy(false).unwrap(),
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, false),
            "{level}",
        );
        if level == "locked" {
            assert_eq!(
                config.privacy[&Kind::Transcribe].media,
                MediaPrivacy::LocalOnly
            );
        }
    }
}

#[test]
fn explicit_local_only_image_privacy_survives_managed_review_and_refuses_without_a_local_engine() {
    let schema = schema::checked();
    let document = json!({
        "privacy": {"image": {"media": "local_only"}},
    });
    let review = |document: &Value| {
        let snapshot = ConfigLayerSnapshot::file(
            MODULE,
            ConfigLayer::User,
            "unused.jsonc",
            Some(serde_json::to_vec(document).unwrap()),
        );
        managed::review_with_schema(
            MODULE,
            ConfigReviewRequest::new(1, vec![snapshot], None),
            schema,
        )
    };
    let reply = review(&document);
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    assert!(reply
        .fields
        .iter()
        .any(|field| field.path == "/privacy/image/media"
            && field.new == subc_client_rs::config::RecordedValue::new(json!("local_only"))));
    let config = managed::validate_with_schema(&document, MODULE, schema).unwrap();
    let refusal = config.image_tool_privacy(false).unwrap_err();
    assert_eq!(refusal.code, "privacy_local_only");
    assert_eq!(refusal.detail.class, RefusalClass::Permanent);
    assert_eq!(
        config.image_tool_privacy(true).unwrap(),
        PrivacyRule::new(MediaPrivacy::LocalOnly, false)
    );

    let incomplete = json!({"privacy": {"image": {}}});
    assert_eq!(review(&incomplete).refusals[0].code, "value_invalid");
}

#[test]
fn non_transcription_rules_only_accept_media_but_keep_the_false_wire_flag() {
    for kind in [Kind::Image, Kind::Synthesize, Kind::Video, Kind::Realtime] {
        let name = kind.as_str();
        let mut document = json!({"privacy": {(name): {"media": "local_only"}}});
        let config = validate_document(&document, MODULE).unwrap();
        assert_eq!(
            serde_json::to_string(&config.privacy[&kind]).unwrap(),
            r#"{"media":"local_only","bias_remote":false}"#,
            "{name}"
        );
        for value in [false, true] {
            document["privacy"][name]["bias_remote"] = json!(value);
            let refusal = validate_document(&document, MODULE).unwrap_err();
            assert_eq!(refusal.code, "value_invalid", "{name}");
            assert_eq!(refusal.paths, [format!("/privacy/{name}/bias_remote")]);
            assert!(Config::from_document(&document).is_err(), "{name}");
        }
    }
}

#[test]
fn provider_request_cap_refuses_zero_and_accepts_one() {
    // Zero would hold every request to the provider in the queue forever.
    let document = json!({"provider_rate_per_min": {"openai-platform": 0}});
    let refusal = validate_document(&document, MODULE).unwrap_err();
    assert_eq!(refusal.code, "value_invalid");
    assert_eq!(refusal.paths, ["/provider_rate_per_min/openai-platform"]);
    // The module also refuses a document that never passed the schema.
    assert!(Config::from_document(&document).is_err());
    let entry =
        &schema::checked().normalized()["properties"]["provider_rate_per_min"]["patternProperties"];
    let entry = entry.as_object().unwrap().values().next().unwrap();
    assert_eq!(entry["minimum"], 1);
    assert!(!entry["description"].as_str().unwrap().contains("Zero"));

    let document = json!({"provider_rate_per_min": {"openai-platform": 1}});
    let config = validate_document(&document, MODULE).unwrap();
    assert_eq!(config.provider_rate_per_min["openai-platform"], 1);
}

#[test]
fn gpt_live_is_the_default_call_model_and_the_realtime_model_is_an_unknown_value() {
    assert_eq!(Config::default().call_model, "openai/gpt-live-1.2");
    let unset = validate_document(&json!({}), MODULE).unwrap();
    assert_eq!(unset.call_model, "openai/gpt-live-1.2");

    let refuse =
        |model: &str| validate_document(&json!({"call_model": model}), MODULE).unwrap_err();
    let unknown = refuse("openai/invented-model");
    let removed = refuse("openai/gpt-realtime-2.1");
    assert_eq!(removed.code, "value_invalid");
    assert_eq!(removed.code, unknown.code);
    assert_eq!(removed.paths, ["/call_model"]);
    assert_eq!(removed.paths, unknown.paths);
    assert_eq!(removed.reasons, unknown.reasons);
}

#[test]
fn call_model_and_gemini_voices_are_titled_pickers() {
    use colliculus_engines::gemini_live::CALL_VOICES;

    let properties = &schema::checked().normalized()["properties"];
    let call_model = &properties["call_model"];
    assert_eq!(call_model["default"], "openai/gpt-live-1.2");
    assert_eq!(
        call_model["oneOf"],
        json!([
            {"const":"openai/gpt-live-1.2","title":"OpenAI GPT-Live 1.2"},
            {"const":"google/gemini-live-1","title":"Google Gemini Live 1"},
            {"const":"google/gemini-live-duplex-1","title":"Google Gemini Live Duplex 1"},
        ])
    );
    // Each model remembers its own choice from the same list of voices.
    for (key, other, model) in [
        (
            "call_voice_gemini",
            "call_voice_gemini_duplex",
            "google/gemini-live-1",
        ),
        (
            "call_voice_gemini_duplex",
            "call_voice_gemini",
            "google/gemini-live-duplex-1",
        ),
    ] {
        let voice = &properties[key];
        assert_eq!(voice["title"], "Call voice");
        assert_eq!(voice["default"], "Fola");
        let choices = voice["oneOf"].as_array().unwrap();
        assert_eq!(choices.len(), 31);
        for (choice, &(name, title)) in choices.iter().zip(CALL_VOICES) {
            assert_eq!(*choice, json!({"const":name,"title":title}));
            let config = validate_document(&json!({"call_model":model, key:name}), MODULE).unwrap();
            assert_eq!(config.call_model, model);
            let chosen = |key| match key {
                "call_voice_gemini" => &config.call_voice_gemini,
                _ => &config.call_voice_gemini_duplex,
            };
            assert_eq!(chosen(key), name);
            assert_eq!(chosen(other), "Fola");
        }
        assert_eq!(
            voice["x-ck-shown-when"],
            json!({"setting":"/call_model", "equals":model})
        );
    }
    for (key, value) in [
        ("call_model", "google/gemini-live-invented"),
        ("call_voice_gemini", "marin"),
        ("call_voice_gemini_duplex", "marin"),
    ] {
        let refusal = validate_document(&json!({key:value}), MODULE).unwrap_err();
        assert_eq!(refusal.paths, [format!("/{key}")]);
    }
}

#[test]
fn gpt_live_voice_is_a_titled_picker_shown_only_for_its_call_model() {
    use colliculus_engines::openai_live::{CALL_VOICES, DEFAULT_VOICE, MODEL};

    assert_eq!(
        crate::config::GPT_LIVE_CALL_MODEL,
        format!("openai/{MODEL}")
    );
    let properties = &schema::checked().normalized()["properties"];
    let voice = &properties["call_voice_gpt_live"];
    assert_eq!(voice["title"], "Call voice");
    assert_eq!(voice["x-ck-level"], "simple");
    assert_eq!(voice["default"], "marin");
    assert_eq!(DEFAULT_VOICE, "marin");
    assert_eq!(Config::default().call_voice_gpt_live, "marin");
    assert_eq!(
        voice["x-ck-shown-when"],
        json!({"setting":"/call_model", "equals":"openai/gpt-live-1.2"})
    );
    let choices = voice["oneOf"].as_array().unwrap();
    // Marin plus the 38 voices in OpenAI's GPT-Live voice table.
    assert_eq!(choices.len(), 39);
    assert_eq!(CALL_VOICES[0], ("marin", "Marin"));
    for (choice, &(name, title)) in choices.iter().zip(CALL_VOICES) {
        assert_eq!(*choice, json!({"const":name,"title":title}));
        let config = validate_document(
            &json!({"call_model":"openai/gpt-live-1.2", "call_voice_gpt_live":name}),
            MODULE,
        )
        .unwrap();
        assert_eq!(config.call_model, "openai/gpt-live-1.2");
        assert_eq!(config.call_voice_gpt_live, name);
    }
    // Voices of the other call models are not GPT-Live voices.
    for value in ["alloy", "Fola", "Marin", "invented-voice"] {
        let refusal =
            validate_document(&json!({"call_voice_gpt_live": value}), MODULE).unwrap_err();
        assert_eq!(refusal.code, "value_invalid", "{value}");
        assert_eq!(refusal.paths, ["/call_voice_gpt_live"], "{value}");
    }
}

#[test]
fn settings_levels_keep_privacy_and_call_voice_simple_and_tuning_expert() {
    let normalized = schema::checked().normalized();
    let properties = normalized["properties"].as_object().unwrap();
    for (key, level) in [
        ("privacy", "simple"),
        ("call_model", "simple"),
        ("call_voice_gemini", "simple"),
        ("call_voice_gemini_duplex", "simple"),
        ("call_voice_gpt_live", "simple"),
        ("provider_rate_per_min", "expert"),
        ("transcribe_concurrency", "expert"),
        ("realtime_concurrency", "expert"),
        ("queue_depth", "expert"),
        ("queue_full_retry_ms", "expert"),
        ("interactive_max_s", "expert"),
        ("vendor_timeout_s", "expert"),
        ("renewal_retry_ms", "expert"),
        ("pack_max_bytes", "expert"),
    ] {
        assert_eq!(properties[key]["x-ck-level"], level, "{key}");
    }
}

#[test]
fn declaration_is_valid_and_matches_documented_settings() {
    let home = Path::new("config-home");
    let declaration = declaration(home);
    assert_eq!(
        Path::new(&declaration.user_file),
        home.join("cortexkit/colliculus.jsonc")
    );
    assert!(declaration.project_dirs.is_empty());
    let schema = Schema::new(declaration.schema).unwrap();
    assert_eq!(
        schema.normalized()["properties"].as_object().unwrap().len(),
        14
    );

    fn check_metadata(schema: &Value, parent: &str) {
        if let Some(fields) = schema["properties"].as_object() {
            for (key, node) in fields {
                let path = format!("{parent}/{key}");
                assert_eq!(node["x-ck-apply"], "module_restart", "{path}");
                assert_eq!(node["x-ck-layers"], json!(["user"]), "{path}");
                // The desktop Settings page shows the title, not the key.
                assert!(
                    node["title"].as_str().is_some_and(|text| !text.is_empty()),
                    "{path} has no title"
                );
                if path != "/privacy" {
                    assert!(
                        node["description"]
                            .as_str()
                            .is_some_and(|text| !text.is_empty()),
                        "{path}"
                    );
                }
                check_metadata(node, &path);
            }
        }
    }
    check_metadata(schema.normalized(), "");
    // Keeping audio or names local is the tighter direction, so a change toward
    // it counts as tightening only.
    for rule in ["transcribe", "stream_transcribe"] {
        let rule = &schema.normalized()["properties"]["privacy"]["properties"][rule]["properties"];
        assert_eq!(rule["media"]["x-ck-bound"], "raise_only");
        assert_eq!(
            rule["media"]["x-ck-ordering"],
            json!(["remote_allowed", "local_only"])
        );
        assert_eq!(rule["bias_remote"]["x-ck-bound"], "lower_only");
        assert_eq!(rule["bias_remote"]["x-ck-ordering"], json!([false, true]));
        // Only Locked keeps audio and names on the person's devices.
        for (leaf, loose, tight) in [
            ("media", json!("remote_allowed"), json!("local_only")),
            ("bias_remote", json!(true), json!(false)),
        ] {
            let marks = &rule[leaf]["x-ck-safety"];
            // A marked leaf needs a default, or the safety level can't read it
            // as matching any level.
            assert_eq!(rule[leaf]["default"], loose, "{leaf} default");
            for level in ["open", "balanced", "careful"] {
                assert_eq!(marks[level]["value"], loose, "{leaf} {level}");
            }
            assert_eq!(marks["locked"]["value"], tight, "{leaf}");
        }
    }
    // The shared optional media rule isn't in the safety-level table.
    let other = &schema.normalized()["properties"]["privacy"]["patternProperties"]
        ["^(synthesize|video|realtime)$"]["properties"];
    assert!(other["media"].get("x-ck-safety").is_none());
    let docs = include_str!("../../../../docs/module/colliculus.md");
    let coverage = subc_config::settings_coverage(schema.normalized(), docs).unwrap();
    assert!(coverage.section_found, "missing Settings section");
    assert!(
        coverage.missing.is_empty(),
        "missing: {:?}",
        coverage.missing
    );
    assert!(
        coverage.unknown.is_empty(),
        "unknown: {:?}",
        coverage.unknown
    );
    assert!(
        coverage.duplicate.is_empty(),
        "duplicate: {:?}",
        coverage.duplicate
    );
    assert_eq!(
        validate_document(&schema.defaults(), MODULE).unwrap(),
        Config::default()
    );
    assert_eq!(
        Config::default().privacy,
        colliculus_core::context::ContextConfig::default().privacy
    );
    // The settings screen labels the audio choice with these titles; the
    // stored values stay the media contract's words.
    for kind in ["transcribe", "stream_transcribe"] {
        assert_eq!(
            schema.normalized()["properties"]["privacy"]["properties"][kind]["properties"]["media"]
                ["oneOf"],
            json!([
                {"const": "remote_allowed", "title": "Cloud engines allowed"},
                {"const": "local_only", "title": "Keep on my devices"},
            ]),
            "{kind}"
        );
    }
    let mut refused = schema.defaults();
    refused["privacy"]["transcribe"] = json!({"media": "cloud", "bias_remote": true});
    assert!(validate_document(&refused, MODULE).is_err());
    refused["privacy"]["transcribe"]["media"] = json!("local_only");
    assert!(validate_document(&refused, MODULE).is_ok());
}

fn tuple(document: Value) -> (Value, BTreeMap<String, Layer>) {
    let tuple = schema::checked()
        .review_tuple(
            &[LayerValue::new(Layer::User, document)],
            &ValidationContext::new(MODULE, None),
        )
        .unwrap();
    (tuple.effective, tuple.sources)
}

fn view(document: Value) -> ConfigView {
    let (effective, sources) = tuple(document);
    ConfigView::new(1, effective, sources, vec![], ConfigStatus::Active)
}

fn review_text(text: &str, base: Option<ConfigView>) -> subc_client_rs::config::ConfigReviewReply {
    let snapshot = ConfigLayerSnapshot::file(
        MODULE,
        ConfigLayer::User,
        "unused.jsonc",
        Some(text.as_bytes().to_vec()),
    );
    review(MODULE, ConfigReviewRequest::new(1, vec![snapshot], base))
}

#[test]
fn review_reports_exact_value_and_source_changes_without_expanding_stream_inheritance() {
    let base = view(json!({}));
    let reply = review_text(
        r#"{
      // The privacy choice also applies to live dictation until overridden.
      "privacy": {"transcribe": {"media":"local_only", "bias_remote": true}},
    }"#,
        Some(base),
    );
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    assert_eq!(reply.fields.len(), 2);
    for (field, path, old, new) in [
        (
            &reply.fields[0],
            "/privacy/transcribe/bias_remote",
            json!(true),
            json!(true),
        ),
        (
            &reply.fields[1],
            "/privacy/transcribe/media",
            json!("remote_allowed"),
            json!("local_only"),
        ),
    ] {
        assert_eq!(field.path, path);
        assert_eq!(field.old, subc_client_rs::config::RecordedValue::new(old));
        assert_eq!(field.new, subc_client_rs::config::RecordedValue::new(new));
        assert_eq!(field.old_source, Layer::Default);
        assert_eq!(field.new_source, Layer::User);
        assert_eq!(field.apply, ApplyKind::ModuleRestart);
    }
}

#[test]
fn review_reports_a_populated_map_and_escapes_its_keys_as_json_pointers() {
    let reply = review_text(
        r#"{"provider_rate_per_min":{"provider/name~test":3}}"#,
        Some(view(json!({}))),
    );
    assert!(reply.refusals.is_empty());
    let [map, entry] = reply.fields.as_slice() else {
        panic!("expected the previously empty map and its new entry");
    };
    assert_eq!(map.path, "/provider_rate_per_min");
    assert_eq!(map.new_source, Layer::User);
    assert_eq!(entry.path, "/provider_rate_per_min/provider~1name~0test");
    assert_eq!(
        entry.new,
        subc_client_rs::config::RecordedValue::new(json!(3))
    );
    assert_eq!(entry.apply, ApplyKind::ModuleRestart);
}

#[test]
fn review_refuses_unknown_keys_bad_values_and_incomplete_privacy_rules() {
    for (text, path) in [
        (r#"{"unknown":1}"#, "/unknown"),
        (r#"{"bias_forwarding":true}"#, "/bias_forwarding"),
        (r#"{"call_voice_openai":"marin"}"#, "/call_voice_openai"),
        (r#"{"call_model":"openai/gpt-realtime-2.1"}"#, "/call_model"),
        (
            r#"{"bias_remote_providers":["openai"]}"#,
            "/bias_remote_providers",
        ),
        (r#"{"transcribe_concurrency":0}"#, "/transcribe_concurrency"),
        (r#"{"realtime_concurrency":-1}"#, "/realtime_concurrency"),
        (r#"{"queue_depth":0}"#, "/queue_depth"),
        (r#"{"queue_full_retry_ms":1.5}"#, "/queue_full_retry_ms"),
        (
            r#"{"provider_rate_per_min":{"openai":-1}}"#,
            "/provider_rate_per_min/openai",
        ),
        (
            r#"{"provider_rate_per_min":{"openai":0}}"#,
            "/provider_rate_per_min/openai",
        ),
        (
            r#"{"privacy":{"transcribe":{"media":"unsafe","bias_remote":true}}}"#,
            "/privacy/transcribe/media",
        ),
        (
            r#"{"privacy":{"transcribe":{"media":"local_only","bias_remote":true,"extra":3}}}"#,
            "/privacy/transcribe/extra",
        ),
        (
            r#"{"privacy":{"transcribe":{"media":"local_only"}}}"#,
            "/privacy/transcribe",
        ),
        (
            r#"{"privacy":{"misspelled":{"media":"local_only","bias_remote":false}}}"#,
            "/privacy/misspelled",
        ),
    ] {
        let reply = review_text(text, None);
        assert!(reply.fields.is_empty(), "accepted {text}");
        assert!(
            reply.refusals[0].paths[0].starts_with(path),
            "{text}: {:?}",
            reply.refusals
        );
    }
}

#[test]
fn live_dictation_privacy_defaults_on_its_own() {
    // Live dictation no longer follows the voice-message rule: unset, it is
    // the schema default, so the safety level reads it the way it is served.
    for (document, expected_media, expected_bias) in [
        (
            json!({"privacy":{"transcribe":{"media":"local_only","bias_remote":false}}}),
            MediaPrivacy::RemoteAllowed,
            true,
        ),
        (
            json!({"privacy":{"transcribe":{"media":"local_only","bias_remote":false},
                           "stream_transcribe":{"media":"local_only","bias_remote":false}}}),
            MediaPrivacy::LocalOnly,
            false,
        ),
    ] {
        let config = validate_document(&view(document).effective, MODULE).unwrap();
        assert_eq!(
            config.privacy[&Kind::StreamTranscribe],
            PrivacyRule::new(expected_media, expected_bias)
        );
        assert_eq!(
            config.privacy[&Kind::Transcribe],
            PrivacyRule::new(MediaPrivacy::LocalOnly, false)
        );
    }
}

#[tokio::test]
async fn apply_builds_once_and_preserves_running_services_on_bad_or_changed_views() {
    let active = Applied::default();
    let initial = view(json!({"queue_depth":7}));
    let mut invalid = initial.clone();
    invalid.effective["queue_depth"] = json!(0);
    let never_build = |_| async { panic!("a refused or unchanged view must not build services") };
    assert!(active
        .apply(invalid.clone(), never_build)
        .await
        .unwrap_err()[0]
        .contains("queue_depth"));
    assert!(active.get().is_none());

    active
        .apply(
            initial.clone(),
            |config| async move { Ok(config.queue_depth) },
        )
        .await
        .unwrap();
    assert_eq!(active.wait().await, &7);
    active.apply(initial, never_build).await.unwrap();
    assert!(active.apply(invalid, never_build).await.unwrap_err()[0].contains("queue_depth"));
    let changed = view(json!({"queue_depth":10}));
    assert!(active.apply(changed, never_build).await.unwrap_err()[0].contains("restart"));
    assert_eq!(active.get(), Some(&7));
}

fn legacy_file(home: &Path) -> PathBuf {
    let legacy = home.join("cortexkit/colliculus/config.toml");
    fs::create_dir_all(legacy.parent().unwrap()).unwrap();
    legacy
}

#[test]
fn migration_preserves_values_and_original_toml_and_never_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let legacy = legacy_file(home);
    let text = "# Old settings\nqueue_depth = 12\nusage_reader = 'reserved:invented-reader'\n\
                context_readers = ['reserved:invented-reader']\n[provider_rate_per_min]\nopenai = 31\n\
                [privacy.transcribe]\nmedia = 'local_only'\nbias_remote = false\n\
                [privacy.image]\nmedia = 'local_only'\nbias_remote = false\n";
    fs::write(&legacy, text).unwrap();
    migrate_legacy_settings(home).unwrap();
    let destination = user_file(home);
    let expected = fs::read(&destination).unwrap();
    let document: Value = serde_json::from_slice(&expected).unwrap();
    assert_eq!(
        document,
        json!({
            "queue_depth":12,
            "provider_rate_per_min":{"openai":31},
            "privacy":{
                "transcribe":{"media":"local_only","bias_remote":false},
                "stream_transcribe":{"media":"local_only","bias_remote":false},
                "image":{"media":"local_only"},
            },
        })
    );
    let config = validate_document(&document, MODULE).unwrap();
    assert_eq!(
        config.privacy[&Kind::StreamTranscribe],
        config.privacy[&Kind::Transcribe]
    );
    assert_eq!(
        config.privacy[&Kind::Image],
        PrivacyRule::new(MediaPrivacy::LocalOnly, false)
    );

    let backup = legacy.with_file_name("config.toml.migrated");
    assert!(!legacy.exists());
    assert_eq!(fs::read_to_string(&backup).unwrap(), text);
    fs::write(&legacy, "queue_depth = 24").unwrap();
    migrate_legacy_settings(home).unwrap();
    assert_eq!(fs::read(&destination).unwrap(), expected);
    assert!(legacy.exists());
    fs::remove_file(&destination).unwrap();
    migrate_legacy_settings(home).unwrap();
    assert!(!destination.exists());
    assert_eq!(fs::read_to_string(backup).unwrap(), text);
}

#[test]
fn migration_logs_once_for_the_kinds_that_had_name_lists_enabled() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(
        "config::tests::migration_logs_once_for_the_kinds_that_had_name_lists_enabled",
    ) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    fs::write(
        legacy_file(home),
        "[privacy.image]\nmedia = 'local_only'\nbias_remote = true\n\
         [privacy.realtime]\nmedia = 'local_only'\nbias_remote = false\n\
         [privacy.synthesize]\nmedia = 'remote_allowed'\nbias_remote = true\n\
         [privacy.video]\nmedia = 'local_only'\nbias_remote = true\n",
    )
    .unwrap();
    migrate_legacy_settings(home).unwrap();
    migrate_legacy_settings(home).unwrap();

    let document: Value = serde_json::from_slice(&fs::read(user_file(home)).unwrap()).unwrap();
    let config = validate_document(&document, MODULE).unwrap();
    for kind in [Kind::Image, Kind::Realtime, Kind::Synthesize, Kind::Video] {
        assert!(document["privacy"][kind.as_str()]
            .get("bias_remote")
            .is_none());
        assert!(!config.privacy[&kind].bias_remote);
    }
    let events = capture.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["kinds"], "image, synthesize, video");
    assert_eq!(events[0]["level"], "INFO");
}

#[test]
fn migration_leaves_invalid_toml_alone() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let legacy = legacy_file(home);
    for original in [
        "[invalid",
        "queue_depth = 0",
        "unknown = true",
        "vendor_timeout_s = 9007199254740992",
    ] {
        fs::write(&legacy, original).unwrap();
        migrate_legacy_settings(home).unwrap();
        assert_eq!(fs::read_to_string(&legacy).unwrap(), original);
        assert!(!user_file(home).exists());
        assert!(!legacy.with_file_name("config.toml.migrated").exists());
    }
}

#[test]
fn a_saved_renewal_wait_below_the_floor_stays_valid_and_counts_as_the_floor() {
    for (saved, used) in [(0, 250), (249, 250), (250, 250), (60_000, 60_000)] {
        let config = validate_document(&json!({"renewal_retry_ms": saved}), MODULE).unwrap();
        assert_eq!(config.renewal_retry_ms, used, "{saved}");
    }
    let config = validate_document(&json!({}), MODULE).unwrap();
    assert_eq!(config.renewal_retry_ms, 5000);
}
