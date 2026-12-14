//! Alfonso media tools pin an engine, then hand durable work to the job driver.

pub(super) mod admission;
mod cancel;
pub(super) mod catalog;
pub(super) mod codes;
mod delivery;
mod inputs;
pub(crate) mod models;
pub(crate) mod pricing;
mod restart;
pub(super) mod runner;
pub(super) mod scope;
mod store;
pub(super) mod transcribe;
mod verdict;

use cortexkit_role_media::describe::Kind;
use serde::{Deserialize, Serialize};

pub(super) use catalog::schema;

pub(super) const NAMES: &[&str] = &[
    "generate_image",
    "media_models",
    "generate_video",
    "generate_speech",
    "transcribe_audio",
    "media_task",
    "media_cancel",
];
pub(super) const TRANSCRIPTION_ENABLED: bool = true;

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

#[cfg(test)]
impl admission::MediaTools {
    pub(super) fn with_test_lane(mut self, lane: runner::RunLane) -> Self {
        self.lane = Some(lane);
        self
    }
}
