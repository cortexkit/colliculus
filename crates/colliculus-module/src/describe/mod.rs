//! Production engine facts shared by describe and manifest registration.

use colliculus_core::store::Migration;
use cortexkit_role_media::{
    describe::{Describe, Engine, Group, Kind, PreferredEngine},
    errors::Refusal,
};
use serde_json::Value;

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
}

impl EngineCatalog {
    pub fn new(mut facts: Describe) -> Self {
        // Even an empty list tells routers that local engines can accept requests
        // with vocabulary hints, dropping them if the engine has no bias limit.
        let preferred = facts.preferred.take().unwrap_or_default();
        Self {
            facts: facts.with_preferred(preferred),
        }
    }

    /// Names the local transcription models that a voice message should go to before
    /// any other engine, the best one first.
    pub fn prefer_local_transcription(self, models: &[String]) -> Self {
        let preferred = models
            .iter()
            .filter_map(|model| {
                self.facts.engines.iter().find(|engine| {
                    engine.local && engine.kind == Kind::Transcribe && engine.model == *model
                })
            })
            .map(|engine| {
                PreferredEngine::new(
                    engine.kind.clone(),
                    engine.provider.clone(),
                    engine.model.clone(),
                )
            })
            .collect();
        Self {
            facts: self.facts.with_preferred(preferred),
        }
    }

    /// The JSON that `role.describe` and the manifest send.
    pub fn declaration(&self) -> serde_json::Result<Value> {
        serde_json::to_value(&self.facts)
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
                    Group::RealtimeLanguages,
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
