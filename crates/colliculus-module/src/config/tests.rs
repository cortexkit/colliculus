use super::{managed::validate_document, *};
use serde_json::{json, Value};
use std::fs;
use subc_client_rs::config::{
    ApplyKind, ConfigLayer, ConfigLayerSnapshot, ConfigReviewRequest, ConfigStatus, ConfigView,
    Layer, LayerValue, Schema, ValidationContext,
};

const MODULE: &str = "colliculus";

#[test]
fn image_tools_off_settings_preserve_wire_bytes() {
    use sha2::{Digest, Sha256};

    let bytes = serde_json::to_vec(&schema::document(false)).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "793ddfbdbeee38f749d1d1cf035a38281e6d71038821ae4612ebbf325395d87d",
    );
    assert!(managed::validate_with_schema(
        &json!({"image":{"approval":"card"}}),
        MODULE,
        schema::checked_for(false),
    )
    .is_err());
}

#[test]
fn image_tools_settings_declare_unmarked_privacy_and_marked_approval() {
    let enabled = declaration(Path::new("config-home")).schema;
    let privacy = &enabled["properties"]["privacy"];
    assert_eq!(
        privacy["properties"]["image"],
        json!({
            "type": "object", "unevaluatedProperties": false, "title": "Images",
            "description": "When unset, cloud engines are allowed with no name list, independent of voice message settings.",
            "required": ["media", "bias_remote"], "x-ck-required": false,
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
                "bias_remote": {
                    "type": "boolean", "title": "Share name list", "description": "Not used: an image prompt carries no name list.",
                    "x-ck-required": true, "x-ck-bound": "lower_only", "x-ck-ordering": [false, true],
                },
            },
        }),
    );
    assert_eq!(
        privacy["patternProperties"],
        json!({
            "^(synthesize|video|realtime)$": schema::document(false)["properties"]["privacy"]
                ["patternProperties"]["^(synthesize|image|video|realtime)$"],
        }),
    );
    assert_eq!(
        enabled["properties"]["image"]["properties"]["approval"],
        json!({
            "type": "string", "default": "none", "title": "Approve each image",
            "description": "Ask before an Alfonso makes images, one card per request. Each image costs money.",
            "x-ck-bound": "raise_only", "x-ck-ordering": ["none", "card"],
            "oneOf": [
                {"const": "none", "title": "Don't ask"},
                {"const": "card", "title": "Ask each time"},
            ],
            "x-ck-safety": {
                "open": {"value": "none", "line": "Alfonsos make images without asking."},
                "balanced": {"value": "none", "line": "Alfonsos make images without asking."},
                "careful": {"value": "none", "line": "Alfonsos make images without asking."},
                "locked": {"value": "card", "line": "You approve each image request first."},
            },
        }),
    );
    let defaults = schema::checked().defaults();
    assert_eq!(defaults["image"]["approval"], "none");
    assert!(defaults.pointer("/privacy/image").is_none());
    let config = validate_document(&json!({"image":{"approval":"card"}}), MODULE).unwrap();
    assert_eq!(config.image.approval, ImageApproval::Card);
}

#[test]
fn image_tool_privacy_does_not_inherit_the_voice_message_rule_at_any_safety_level() {
    let schema = schema::checked_for(true);
    let normalized = schema.normalized();
    let voice = &normalized["properties"]["privacy"]["properties"]["transcribe"]["properties"];
    let approval = &normalized["properties"]["image"]["properties"]["approval"];
    for level in ["open", "balanced", "careful", "locked"] {
        // The module reads written settings, not the daemon's safety level.
        let document = json!({
            "image": {"approval": approval["x-ck-safety"][level]["value"]},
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
            assert_eq!(config.image.approval, ImageApproval::Card);
        } else {
            assert_eq!(config.image.approval, ImageApproval::None);
        }
    }
}

#[test]
fn explicit_local_only_image_privacy_survives_managed_review_and_refuses_without_a_local_engine() {
    let schema = schema::checked_for(true);
    let document = json!({
        "image": {"approval": "card"},
        "privacy": {"image": {"media": "local_only", "bias_remote": false}},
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

    let incomplete = json!({"privacy": {"image": {"media": "local_only"}}});
    assert_eq!(review(&incomplete).refusals[0].code, "value_invalid");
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
        13 + usize::from(crate::service::IMAGE_TOOLS_ENABLED)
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
    let pattern = if crate::service::IMAGE_TOOLS_ENABLED {
        "^(synthesize|video|realtime)$"
    } else {
        "^(synthesize|image|video|realtime)$"
    };
    let other =
        &schema.normalized()["properties"]["privacy"]["patternProperties"][pattern]["properties"];
    assert!(other["media"].get("x-ck-safety").is_none());
    // The image settings are documented for installations that serve the tool.
    let documented = schema::checked_for(true);
    let docs = include_str!("../../../../docs/module/colliculus.md");
    let coverage = subc_config::settings_coverage(documented.normalized(), docs).unwrap();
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
        (
            r#"{"bias_remote_providers":["openai"]}"#,
            "/bias_remote_providers",
        ),
        (r#"{"transcribe_concurrency":0}"#, "/transcribe_concurrency"),
        (r#"{"realtime_concurrency":-1}"#, "/realtime_concurrency"),
        (r#"{"queue_depth":0}"#, "/queue_depth"),
        (r#"{"queue_full_retry_ms":1.5}"#, "/queue_full_retry_ms"),
        (r#"{"usage_reader":""}"#, "/usage_reader"),
        (r#"{"context_readers":[""]}"#, "/context_readers"),
        (
            r#"{"provider_rate_per_min":{"openai":-1}}"#,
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
    let text = "# Old settings\nqueue_depth = 12\n[provider_rate_per_min]\nopenai = 31\n\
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
                "image":{"media":"local_only","bias_remote":false},
            },
        })
    );
    let config = validate_document(&document, MODULE).unwrap();
    assert_eq!(
        config.privacy[&Kind::StreamTranscribe],
        config.privacy[&Kind::Transcribe]
    );
    assert_eq!(config.privacy[&Kind::Image].media, MediaPrivacy::LocalOnly);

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
