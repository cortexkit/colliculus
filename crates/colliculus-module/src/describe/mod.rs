//! Production engine facts shared by describe and manifest registration.

use colliculus_core::store::Migration;
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit},
    describe::{Describe, Engine, Group, Kind, LatencyClass},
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
}

impl Default for EngineCatalog {
    fn default() -> Self {
        Self::new(
            Describe::new(
                vec![Group::Jobs, Group::UsageFeed, Group::BiasPacks],
                engines(),
            )
            .with_jobs_survive_restart(true),
        )
    }
}

pub fn engines() -> Vec<Engine> {
    [
        (
            "openai",
            "gpt-transcribe",
            vec!["audio/mp4", "audio/mpeg", "audio/wav", "audio/flac"],
            26_214_400,
            1_500_000,
            50,
        ),
        (
            "google",
            "gemini-3.8-flash",
            vec!["audio/wav", "audio/mpeg", "audio/flac"],
            14_680_064,
            3_600_000,
            100,
        ),
    ]
    .into_iter()
    .map(|(provider, model, formats, bytes, duration, phrases)| {
        Engine::new(
            Kind::Transcribe,
            provider.into(),
            model.into(),
            false,
            formats.into_iter().map(String::from).collect(),
            LatencyClass::Interactive,
        )
        .with_languages(
            ["en", "tr", "de", "fr", "es", "it", "pt", "nl"]
                .into_iter()
                .map(String::from)
                .collect(),
        )
        .with_max_input_bytes(bytes)
        .with_max_duration_ms(duration)
        .with_bias_limit(BiasLimit::new(BiasUnit::Phrase, phrases))
    })
    .collect()
}

#[cfg(test)]
mod tests;
