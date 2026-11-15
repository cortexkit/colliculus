//! Production engine facts shared by describe and manifest registration.

use colliculus_core::store::Migration;
use cortexkit_role_media::{
    describe::{Describe, Engine, Group, Kind},
    errors::Refusal,
};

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
    pub fn new(facts: Describe) -> Self {
        Self { facts }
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
