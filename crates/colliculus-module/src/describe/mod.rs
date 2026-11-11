//! Production engine facts shared by describe and manifest registration.

use colliculus_core::store::Migration;
use cortexkit_role_media::{
    describe::{Describe, Engine, Group},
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
                vec![Group::Jobs, Group::UsageFeed, Group::BiasPacks],
                engines,
            )
            .with_jobs_survive_restart(true),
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
        .map(|row| row.engine)
        .collect()
}

#[cfg(test)]
mod tests;
