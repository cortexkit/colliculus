use serde_json::{json, Value};
use std::sync::OnceLock;
use subc_client_rs::config::Schema;

const IDENTIFIER: &str = r"^[^\s\p{Cc}]{1,256}$";
// Settings digests use canonical JSON, which only admits exactly representable integers.
const MAX_INTEGER: u64 = (1 << 53) - 1;

pub(super) fn document(image_tools_enabled: bool) -> Value {
    let other_kinds = if image_tools_enabled {
        "^(synthesize|video|realtime)$"
    } else {
        "^(synthesize|image|video|realtime)$"
    };
    let mut document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Voice and Media",
        "type": "object",
        "unevaluatedProperties": false,
        "x-ck-apply": "module_restart",
        "x-ck-layers": ["user"],
        "properties": {
            "privacy": {
                "type": "object",
                "title": "Privacy",
                "unevaluatedProperties": false,
                "properties": {
                    "transcribe": with_safety_levels(privacy_rule(
                        "Voice messages",
                        "Controls privacy for voice messages.",
                        "Choose whether voice message audio can go to a cloud engine or stays on your devices.",
                        "Allow the name list to go to a cloud engine with a voice message.",
                        true,
                    ), SafetyLines {
                        media_loose: "Voice messages use cloud speech engines",
                        media_tight: "Voice messages stay on your devices",
                        names_loose: "Agent names go with voice messages for better transcripts",
                        names_tight: "Agent names never go with voice messages",
                    }),
                    "stream_transcribe": with_safety_levels(privacy_rule(
                        "Live dictation",
                        "Controls privacy for live dictation.",
                        "Choose whether live dictation audio can go to a cloud engine or stays on your devices.",
                        "Allow the name list to go to a cloud engine with live dictation.",
                        true,
                    ), SafetyLines {
                        media_loose: "Live dictation uses cloud speech engines",
                        media_tight: "Live dictation stays on your devices",
                        names_loose: "Agent names go with live dictation for better transcripts",
                        names_tight: "Agent names never go with live dictation",
                    }),
                },
                "patternProperties": {
                    (other_kinds): privacy_rule(
                        "Other media",
                        "Override privacy for this type of media.",
                        "Choose whether media can go to a cloud engine or stays on your devices.",
                        "Allow the name list to go to a cloud engine with this media.",
                        false,
                    ),
                },
            },
            "voice_front_voice": {"type": "string", "default": "marin", "title": "Call voice",
                "description": "Choose the voice you hear on calls."},
            "provider_rate_per_min": {
                "type": "object", "default": {}, "unevaluatedProperties": false,
                "title": "Provider request caps",
                "description": "Set a cap on requests per minute for each provider. Providers without a cap are not rate limited.",
                "patternProperties": {(IDENTIFIER): {
                    "type": "integer", "minimum": 0, "maximum": MAX_INTEGER, "x-ck-required": false,
                    "title": "Requests per minute",
                    "description": "The cap on requests per minute for this provider. Zero prevents requests.",
                }},
            },
            "transcribe_concurrency": integer(2, 1, "Transcriptions at once", "Set how many transcription jobs can run at once."),
            "realtime_concurrency": integer(4, 1, "Calls and dictation at once", "Set how many calls and live dictation sessions can run at once, together."),
            "queue_depth": integer(32, 1, "Queue size", "Set how many jobs can wait."),
            "queue_full_retry_ms": integer(5000, 0, "Retry wait when queue is full", "Set how long callers are told to wait when the queue is full, in milliseconds."),
            "interactive_max_s": integer(120, 0, "Short recording limit", "Keep a slot free for recordings up to this length, in seconds, so longer recordings do not hold them up."),
            "vendor_timeout_s": integer(300, 0, "Provider timeout", "Set how long a provider request may take, in seconds."),
            "renewal_retry_ms": integer(5000, 0, "Renewal retry wait", "Set how soon to retry a refused permission renewal for a long job, in milliseconds."),
            "pack_max_bytes": integer(65536, 0, "Name list size limit", "Set the largest name list sent with a job, in bytes."),
            "usage_reader": {"type": "string", "pattern": IDENTIFIER, "default": "reserved:astrocyte",
                "title": "Usage reader",
                "description": "Choose the module allowed to read usage records. The default is Spending Tracker."},
            "context_readers": {"type": "array", "default": ["reserved:callosum", "operator_app:alfonso-desktop"],
                "title": "Name list readers",
                "description": "Choose who may read name lists. The default is Connected Devices and the Alfonso desktop app on this computer.",
                "items": identifier("The ID of a module allowed to read name lists.")},
        },
    });
    if image_tools_enabled {
        let mut images = privacy_rule(
            "Images",
            "When unset, cloud engines are allowed with no name list, independent of voice message settings.",
            "Choose whether images can use a cloud engine or must stay on your devices.",
            "Not used: an image prompt carries no name list.",
            false,
        );
        images["properties"]["media"]["title"] = json!("Images");
        document["properties"]["privacy"]["properties"]["image"] = images;
        document["properties"]["image"] = json!({
            "type": "object", "title": "Image generation", "unevaluatedProperties": false,
            "description": "Controls how Alfonsos make images.",
            "properties": {
                "approval": {
                    "type": "string", "default": "none", "title": "Approve each image",
                    "description": "Ask before an Alfonso makes images, one card per request. Each image costs money.",
                    "x-ck-bound": "raise_only", "x-ck-ordering": ["none", "card"],
                    "oneOf": [
                        {"const": "none", "title": "Don't ask"},
                        {"const": "card", "title": "Ask each time"},
                    ],
                    "x-ck-safety": safety_levels(
                        json!("none"), json!("card"),
                        "Alfonsos make images without asking.",
                        "You approve each image request first.",
                    ),
                },
            },
        });
    }
    document
}

fn privacy_rule(title: &str, description: &str, media: &str, bias: &str, defaulted: bool) -> Value {
    let mut rule = json!({
        "type": "object", "unevaluatedProperties": false, "title": title, "description": description,
        "required": ["media", "bias_remote"],
        "properties": {
            // Bounds name the safer direction, so a change that only keeps media
            // or names local is recognised as tightening and needs no approval
            // prompt from the desktop app.
            "media": {"type": "string", "title": "Audio", "description": media, "oneOf": [
                {"const": "remote_allowed", "title": "Cloud engines allowed"},
                {"const": "local_only", "title": "Keep on my devices"},
            ], "x-ck-bound": "raise_only", "x-ck-ordering": ["remote_allowed", "local_only"]},
            "bias_remote": {"type": "boolean", "title": "Share name list", "description": bias,
                "x-ck-bound": "lower_only", "x-ck-ordering": [false, true]},
        },
    });
    if defaulted {
        rule["properties"]["media"]["default"] = json!("remote_allowed");
        rule["properties"]["bias_remote"]["default"] = json!(true);
    } else {
        // A static default would mask the runtime rule for an unset policy.
        rule["x-ck-required"] = json!(false);
        rule["properties"]["media"]["x-ck-required"] = json!(true);
        rule["properties"]["bias_remote"]["x-ck-required"] = json!(true);
    }
    rule
}

/// The setup cards and the Safety level page show these per setting, so each
/// names the feature it covers.
struct SafetyLines {
    media_loose: &'static str,
    media_tight: &'static str,
    names_loose: &'static str,
    names_tight: &'static str,
}

/// What each safety level sets for a speech feature. Only Locked keeps audio
/// and names on the person's devices. Voice messages and live dictation carry
/// the same values, so a level covers both.
fn with_safety_levels(mut rule: Value, lines: SafetyLines) -> Value {
    rule["properties"]["media"]["x-ck-safety"] = safety_levels(
        json!("remote_allowed"),
        json!("local_only"),
        lines.media_loose,
        lines.media_tight,
    );
    rule["properties"]["bias_remote"]["x-ck-safety"] = safety_levels(
        json!(true),
        json!(false),
        lines.names_loose,
        lines.names_tight,
    );
    rule
}

fn safety_levels(open: Value, locked: Value, loose: &str, tight: &str) -> Value {
    json!({
        "open": {"value": open, "line": loose},
        "balanced": {"value": open, "line": loose},
        "careful": {"value": open, "line": loose},
        "locked": {"value": locked, "line": tight},
    })
}

fn identifier(description: &str) -> Value {
    json!({"type": "string", "pattern": IDENTIFIER, "description": description, "x-ck-required": true})
}

fn integer(default: u64, minimum: u64, title: &str, description: &str) -> Value {
    json!({"type": "integer", "minimum": minimum, "maximum": MAX_INTEGER,
        "default": default, "title": title, "description": description})
}

pub(super) fn checked() -> &'static Schema {
    checked_for(crate::service::IMAGE_TOOLS_ENABLED)
}

pub(super) fn checked_for(image_tools_enabled: bool) -> &'static Schema {
    static OFF: OnceLock<Schema> = OnceLock::new();
    static ON: OnceLock<Schema> = OnceLock::new();
    let schema = if image_tools_enabled { &ON } else { &OFF };
    schema.get_or_init(|| {
        Schema::new(document(image_tools_enabled)).expect("Voice and Media schema must be valid")
    })
}
