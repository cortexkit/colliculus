//! Production engine facts shared by describe and manifest registration.

use colliculus_core::store::Migration;
use cortexkit_role_media::{
    describe::{Describe, Engine, Group, Kind},
    errors::Refusal,
};
use serde_json::{json, Value};

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub fn describe() -> Result<Describe, Refusal> {
    Ok(EngineCatalog::default().facts)
}

/// One set of engine and group facts feeds role.describe and the manifest's media declaration.
#[derive(Clone)]
pub struct EngineCatalog {
    pub facts: Describe,
    preferred: Vec<String>,
}

impl EngineCatalog {
    pub fn new(facts: Describe) -> Self {
        Self {
            facts,
            preferred: Vec::new(),
        }
    }

    /// Names the local transcription models that a voice message should go to before
    /// any other engine, the best one first.
    pub fn with_preferred(mut self, models: Vec<String>) -> Self {
        self.preferred = models;
        self
    }

    /// The JSON that `role.describe` and the manifest send.
    ///
    /// `preferred` is added here because `Describe` has no such member before version
    /// 0.3.4 of `cortexkit-role-media`. With that version it moves into the type.
    pub fn declaration(&self) -> serde_json::Result<Value> {
        let mut declaration = serde_json::to_value(&self.facts)?;
        let preferred: Vec<_> = self
            .preferred
            .iter()
            .filter_map(|model| {
                self.facts.engines.iter().find(|engine| {
                    engine.local && engine.kind == Kind::Transcribe && engine.model == *model
                })
            })
            .map(|engine| {
                json!({"kind": engine.kind, "provider": engine.provider, "model": engine.model})
            })
            .collect();
        if !preferred.is_empty() {
            declaration["preferred"] = Value::Array(preferred);
        }
        Ok(declaration)
    }

    pub fn from_engines(engines: Vec<Engine>) -> Self {
        Self::new(
            Describe::new(
                vec![
                    Group::Jobs,
                    Group::UsageFeed,
                    Group::BiasPacks,
                    Group::StreamTranscribe,
                    Group::Realtime,
                    Group::VoiceFront,
                    Group::WordTimes,
                ],
                engines,
            )
            .with_jobs_survive_restart(true)
            .with_token_max_ttl_ms(60000)
            .with_call_silence_timeout_s(60),
        )
    }
}

impl Default for EngineCatalog {
    fn default() -> Self {
        Self::from_engines(engines())
    }
}

pub fn engines() -> Vec<Engine> {
    colliculus_engines::rows::compiled_rows()
        .expect("compiled engine rows must parse")
        .into_iter()
        .filter(|row| serves_kind(&row.engine.kind))
        .map(|row| row.engine)
        .collect()
}

/// Compiled inventory is not a declaration until its operations are served.
pub(crate) fn serves_kind(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::Transcribe
            | Kind::Synthesize
            | Kind::Image
            | Kind::Video
            | Kind::StreamTranscribe
            | Kind::Realtime
    )
}

#[cfg(test)]
mod tests;
