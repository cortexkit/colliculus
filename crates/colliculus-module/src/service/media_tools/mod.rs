//! Alfonso media tools pin an engine, then hand durable work to the job driver.

pub(super) mod admission;
mod artifact_input;
mod cancel;
pub(super) mod catalog;
pub(super) mod codes;
mod delivery;
mod gates;
mod inputs;
mod key_check;
pub(crate) mod models;
mod output;
pub(crate) mod pricing;
mod restart;
pub(super) mod runner;
pub(super) mod scope;
mod start_image;
mod store;
mod transcribe;
mod verdict;

use cortexkit_role_media::describe::Kind;
use serde::{Deserialize, Serialize};

pub(super) use catalog::schema;
pub(super) use store::MIGRATIONS as migrations;

pub(super) const NAME: &str = "media";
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

    /// The kind's name in `route.media_choices`. Routing uses the tool's own
    /// words there, not the engine kinds `synthesize` and `transcribe`, and
    /// answers a name it doesn't know with an empty list.
    pub fn choices_kind(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::Video => "video",
            Self::Speech => "speech",
            Self::Transcription => "transcription",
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

    pub(super) fn task_gates_idle(&self) -> bool {
        self.gates.is_empty()
    }
}
