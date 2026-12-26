use super::{
    LocalSpeechModel, DEFAULT_CALL_MODEL, GEMINI_CALL_MODEL, GEMINI_DUPLEX_CALL_MODEL,
    GPT_LIVE_CALL_MODEL,
};
use colliculus_engines::{gemini_live, openai_live};
use serde_json::{json, Value};
use std::sync::OnceLock;
use subc_client_rs::config::Schema;

const IDENTIFIER: &str = r"^[^\s\p{Cc}]{1,256}$";
// Settings digests use canonical JSON, which only admits exactly representable integers.
const MAX_INTEGER: u64 = (1 << 53) - 1;

pub(super) fn document() -> Value {
    let mut document = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Voice and Media",
        "type": "object",
        "unevaluatedProperties": false,
        // A setting can't count at once if the group around it needs a restart. So each
        // of the others says below that it does.
        "x-ck-apply": "live",
        "x-ck-layers": ["user"],
        "properties": {
            "privacy": {
                "type": "object",
                "title": "Privacy",
                "x-ck-level": "simple",
                "unevaluatedProperties": false,
                "properties": {
                    "transcribe": with_safety_levels(speech_privacy_rule(
                        "Voice messages and Fonso transcripts",
                        "Controls privacy for voice messages and audio a Fonso transcribes.",
                        "Choose whether voice message audio or audio a Fonso transcribes can go to a cloud engine or stays on your devices.",
                        "Send the names of your Fonsos, projects and modules with a voice message or audio a Fonso transcribes, so the cloud engine spells them right.",
                    ), SafetyLines {
                        media_loose: "Voice messages and Fonso transcripts can use cloud speech engines",
                        media_tight: "Audio for voice messages and Fonso transcripts stays on your devices",
                        names_loose: "Fonso names go with voice messages and Fonso transcripts for better spelling",
                        names_tight: "Fonso names never go with voice messages or Fonso transcripts",
                    }),
                    "stream_transcribe": with_safety_levels(speech_privacy_rule(
                        "Live dictation",
                        "Controls privacy for live dictation.",
                        "Choose whether live dictation audio can go to a cloud engine or stays on your devices.",
                        "Send the names of your Fonsos, projects and modules with live dictation, so the cloud engine spells them right.",
                    ), SafetyLines {
                        media_loose: "Live dictation uses cloud speech engines",
                        media_tight: "Live dictation stays on your devices",
                        names_loose: "Fonso names go with live dictation for better transcripts",
                        names_tight: "Fonso names never go with live dictation",
                    }),
                },
                "patternProperties": {
                    "^(synthesize|video|realtime)$": optional_media_privacy_rule(
                        "Other media",
                        "Override privacy for this type of media.",
                        "Choose whether media can go to a cloud engine or stays on your devices.",
                    ),
                },
            },
            "call_model": picker("Call model", "The model you talk with on calls with a Fonso.", DEFAULT_CALL_MODEL, &[
                (GPT_LIVE_CALL_MODEL, "OpenAI GPT-Live 1.2"),
                (GEMINI_CALL_MODEL, "Google Gemini Live 1"),
                (GEMINI_DUPLEX_CALL_MODEL, "Google Gemini Live Duplex 1"),
            ]),
            "call_voice_gemini": voice_picker(
                gemini_live::DEFAULT_VOICE, gemini_live::CALL_VOICES, GEMINI_CALL_MODEL,
            ),
            "call_voice_gemini_duplex": voice_picker(
                gemini_live::DEFAULT_VOICE, gemini_live::CALL_VOICES, GEMINI_DUPLEX_CALL_MODEL,
            ),
            "call_voice_gpt_live": voice_picker(
                openai_live::DEFAULT_VOICE, openai_live::CALL_VOICES, GPT_LIVE_CALL_MODEL,
            ),
            "voice_message_order": live(picker(
                "Voice messages",
                "Choose whether a voice message is turned into text on this computer first, which is free and keeps the recording here, or by an online service first.",
                "local_first",
                &[("local_first", "On this computer first"), ("online_first", "Online first")],
            )),
            "local_speech_model": live(picker(
                "Speech model on this computer",
                "Choose the model that turns speech into text on this computer. Qwen3-ASR gets names right more often and notices languages it doesn't know. With Parakeet, Voice and Media compares the finished text with your names.",
                LocalSpeechModel::Qwen3Asr.id(),
                &[
                    (LocalSpeechModel::Qwen3Asr.id(), "Qwen3-ASR"),
                    (LocalSpeechModel::Parakeet.id(), "Parakeet"),
                ],
            )),
            "provider_rate_per_min": {
                "type": "object", "default": {}, "unevaluatedProperties": false,
                "title": "Provider request caps",
                "x-ck-level": "expert",
                "description": "Set a cap on requests per minute for each provider. Providers without a cap are not rate limited.",
                "patternProperties": {(IDENTIFIER): {
                    "type": "integer", "minimum": 1, "maximum": MAX_INTEGER, "x-ck-required": false,
                    "title": "Requests per minute",
                    "description": "The cap on requests per minute for this provider.",
                }},
            },
            "transcribe_concurrency": integer(2, 1, "Transcriptions at once", "Set how many transcription jobs can run at once."),
            "realtime_concurrency": integer(4, 1, "Calls and dictation at once", "Set how many calls and live dictation sessions can run at once, together."),
            "queue_depth": integer(32, 1, "Queue size", "Set how many jobs can wait."),
            "queue_full_retry_ms": integer(5000, 0, "Retry wait when queue is full", "Set how long callers are told to wait when the queue is full, in milliseconds."),
            "interactive_max_s": integer(120, 0, "Short recording limit", "Keep a slot free for recordings up to this length, in seconds, so longer recordings do not hold them up."),
            "vendor_timeout_s": integer(300, 0, "Provider timeout", "Set how long a provider request may take, in seconds. Videos, most images and long recordings have their own, longer limits."),
            "renewal_retry_ms": integer(5000, 0, "Renewal retry wait", "Set how soon Voice and Media asks AI Model Routing again after it refused to renew a permission, and how long a report of a call or dictation may take before it is sent again, in milliseconds. Anything below 250 counts as 250."),
            "pack_max_bytes": integer(65536, 0, "Spelling hints size limit", "Set how many bytes of Fonso, project and module names can go with a recording to help spelling."),
        },
    });
    let mut images = optional_media_privacy_rule(
        "Images",
        "When unset, cloud engines are allowed and no spelling hints are sent, independent of voice message settings.",
        "Choose whether images can use a cloud engine or must stay on your devices.",
    );
    images["properties"]["media"]["title"] = json!("Images");
    document["properties"]["privacy"]["properties"]["image"] = images;
    // Alfonso offers exactly these models in its model picker, under the names given
    // here. With `model_ref`, Alfonso 0.2.1 would offer the models of chats instead.
    document["properties"]["call_model"]["x-ck-kind"] = json!("model_choice");
    for setting in document["properties"]
        .as_object_mut()
        .expect("the settings are an object")
        .values_mut()
    {
        if setting.get("x-ck-apply").is_none() {
            setting["x-ck-apply"] = json!("module_restart");
        }
    }
    document
}

/// Marks a setting that counts at once, also for a module that runs.
fn live(mut setting: Value) -> Value {
    setting["x-ck-apply"] = json!("live");
    setting
}

fn picker(title: &str, description: &str, default: &str, choices: &[(&str, &str)]) -> Value {
    let choices: Vec<_> = choices
        .iter()
        .map(|(value, title)| json!({"const": value, "title": title}))
        .collect();
    json!({"type": "string", "title": title, "description": description,
        "default": default, "x-ck-level": "simple", "oneOf": choices})
}

/// Each call model has its own key and remembers its own voice, also when two
/// models offer the same voices: the hint that shows a row can name one value
/// only. A person sees one "Call voice" row, because only the chosen model's
/// picker shows. The settings page orders rows by key, so the shared `call_voice_`
/// prefix keeps that row directly under `call_model`.
fn voice_picker(default: &str, choices: &[(&str, &str)], model: &str) -> Value {
    let mut voice = picker(
        "Call voice",
        "The voice you hear on calls with a Fonso.",
        default,
        choices,
    );
    voice["x-ck-shown-when"] = json!({"setting": "/call_model", "equals": model});
    voice
}

fn media_privacy_rule(title: &str, description: &str, media: &str) -> Value {
    json!({
        "type": "object", "unevaluatedProperties": false, "title": title, "description": description,
        "required": ["media"],
        "properties": {
            // Bounds name the safer direction, so a change that only keeps media
            // or names local is recognised as tightening and needs no approval
            // prompt from the desktop app.
            "media": {"type": "string", "title": "Audio", "description": media, "oneOf": [
                {"const": "remote_allowed", "title": "Cloud engines allowed"},
                {"const": "local_only", "title": "Keep on my devices"},
            ], "x-ck-bound": "raise_only", "x-ck-ordering": ["remote_allowed", "local_only"]},
        },
    })
}

fn optional_media_privacy_rule(title: &str, description: &str, media: &str) -> Value {
    let mut rule = media_privacy_rule(title, description, media);
    // A static default would mask the runtime rule for an unset policy.
    rule["x-ck-required"] = json!(false);
    rule["properties"]["media"]["x-ck-required"] = json!(true);
    rule
}

fn speech_privacy_rule(title: &str, description: &str, media: &str, bias: &str) -> Value {
    let mut rule = media_privacy_rule(title, description, media);
    rule["required"] = json!(["media", "bias_remote"]);
    rule["properties"]["media"]["default"] = json!("remote_allowed");
    rule["properties"]["bias_remote"] = json!({
        "type": "boolean", "title": "Send spelling hints", "description": bias,
        "default": true, "x-ck-bound": "lower_only", "x-ck-ordering": [false, true],
    });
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

fn integer(default: u64, minimum: u64, title: &str, description: &str) -> Value {
    json!({"type": "integer", "minimum": minimum, "maximum": MAX_INTEGER,
        "default": default, "title": title, "description": description, "x-ck-level": "expert"})
}

pub(super) fn checked() -> &'static Schema {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    SCHEMA.get_or_init(|| Schema::new(document()).expect("Voice and Media schema must be valid"))
}
