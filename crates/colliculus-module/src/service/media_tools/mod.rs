//! Alfonso media tools pin an engine, then hand durable work to the job driver.

pub(super) mod admission;
mod cancel;
pub(super) mod codes;
mod delivery;
mod inputs;
pub(crate) mod models;
pub(crate) mod pricing;
mod restart;
pub(super) mod runner;
pub(super) mod scope;
mod store;
mod verdict;

use cortexkit_role_media::describe::Kind;
use cortexkit_role_tool_provider::catalog::{schema_digest, CapabilityGuide, CatalogTool};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::call_mode::CallMode;

use codes::Code;

pub(super) const NAMES: &[&str] = &[
    "generate_image",
    "media_models",
    "generate_video",
    "generate_speech",
    "transcribe_audio",
    "media_task",
    "media_cancel",
];
pub(super) const TRANSCRIPTION_ENABLED: bool = false;
pub(super) const GUIDE_TAG: &str = "colliculus:media/v1";

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum MediaKind {
    Image,
    Video,
    Speech,
    Transcription,
}

impl MediaKind {
    pub fn from_tool(name: &str) -> Option<Self> {
        match name {
            "generate_image" => Some(Self::Image),
            "generate_video" => Some(Self::Video),
            "generate_speech" => Some(Self::Speech),
            "transcribe_audio" => Some(Self::Transcription),
            _ => None,
        }
    }

    pub fn consumer(self) -> &'static str {
        match self {
            Self::Image => "colliculus.agent.image",
            Self::Video => "colliculus.agent.video",
            Self::Speech => "colliculus.agent.speech",
            Self::Transcription => "colliculus.agent.transcription",
        }
    }

    pub fn kind(self) -> Kind {
        match self {
            Self::Image => Kind::Image,
            Self::Video => Kind::Video,
            Self::Speech => Kind::Synthesize,
            Self::Transcription => Kind::Transcribe,
        }
    }

    pub fn budget_kind(self) -> cortexkit_role_budget::MediaKind {
        use cortexkit_role_budget::MediaKind as BudgetKind;
        match self {
            Self::Image => BudgetKind::Image,
            Self::Video => BudgetKind::Video,
            Self::Speech => BudgetKind::Speech,
            Self::Transcription => BudgetKind::Transcription,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Image => "Make images",
            Self::Video => "Make video",
            Self::Speech => "Make speech",
            Self::Transcription => "Transcribe audio",
        }
    }
}

pub(super) fn schema(name: &str) -> Value {
    let string = || json!({"type":"string","minLength":1});
    let (mut properties, mut required) = match name {
        "media_models" => (
            json!({"kind":{"enum":["image", "video", "speech", "transcription"]}}),
            vec!["kind"],
        ),
        "media_task" | "media_cancel" => (json!({"task_id":string()}), vec!["task_id"]),
        "generate_image" => (
            json!({
                "prompt":string(), "size":string(), "aspect_ratio":string(), "resolution":string(),
                "format":string(), "count":{"type":"integer","minimum":1,"maximum":4,"default":1},
            }),
            vec!["prompt"],
        ),
        "generate_video" => (
            json!({
                "prompt":string(), "duration_s":{"type":"integer","minimum":1},
                "aspect_ratio":string(), "resolution":string(), "audio":{"type":"boolean","default":false},
            }),
            vec!["prompt", "duration_s", "aspect_ratio"],
        ),
        "generate_speech" => (
            json!({"text":string(), "voice":string(), "format":string()}),
            vec!["text", "voice"],
        ),
        "transcribe_audio" => (
            json!({"artifact_id":string(), "language":string()}),
            vec!["artifact_id"],
        ),
        _ => unreachable!("unknown media tool"),
    };
    if MediaKind::from_tool(name).is_some() {
        properties["provider"] = string();
        properties["model"] = string();
        required.extend(["provider", "model"]);
    }
    let mut schema = json!({"type":"object", "additionalProperties":false,
        "properties":properties, "required":required});
    if name == "generate_image" {
        schema["oneOf"] = json!([{"required":["size"]},{"required":["aspect_ratio"]}]);
    }
    schema
}

pub(super) fn catalog_tool(name: &str) -> CatalogTool {
    let schema = schema(name);
    CatalogTool::new(
        name,
        schema_digest(&schema).expect("fixed schema"),
        1,
        schema,
    )
    .with_capabilities(vec![GUIDE_TAG.into()])
    .with_modes(vec![CallMode::Classic, CallMode::Codemode])
    .with_execution_mode(cortexkit_role_tool_provider::reply_custody::ExecutionMode::Unfenceable)
}

pub(super) fn guide() -> CapabilityGuide {
    let mut guide = CapabilityGuide::titled(
        "Make media",
        "Generate images, video and speech with a pinned engine.",
    );
    let rules = "Use media_models with kind image, video or speech to find a provider and model, check its limits and read its estimated and maximum prices in US nanodollars. Local engines have no estimate. Pass the exact provider and model to the generation tool. Image takes a prompt and either size or aspect_ratio (optionally with resolution), format and count (1–4). Video takes a prompt, duration_s, aspect_ratio, and optional resolution and audio. Use only declared sizes, aspect ratios, resolutions and video duration limits. Speech takes text, a required listed voice, and optional format; engines without declared voices are unavailable. Transcription is not yet available. The tool returns a task_id and either accepted or waiting_approval. Use media_task for structured status, artifact ids and failure details, or media_cancel to stop the task. Do not start a duplicate task while waiting for the person. The estimate predicts spend; the maximum sizes the hold, not a limit on the engine's output.";
    let codes = [
        Code::WorkerUnsupported,
        Code::TaskNotFound,
        Code::RouteUnavailable,
        Code::ArtifactUnavailable,
        Code::EngineUnavailable,
        Code::InvalidParams,
        Code::PrivacyLocalOnly,
        Code::PriceUnknown,
        Code::InputUnavailable,
        Code::SpendCheckUnavailable,
        Code::SpendLimitReached,
        Code::Declined,
        Code::TaskUnavailable,
        Code::ApprovalExpired,
        Code::PinUnavailable,
        Code::PriceChanged,
        Code::ScopeUnavailable,
        Code::EngineFailed,
        Code::Interrupted,
    ];
    guide.guide = rules.to_owned();
    for code in codes {
        use std::fmt::Write;
        let _ = write!(guide.guide, "\n- `{}`: {}", code.as_str(), code.message());
    }
    guide
}
