//! Shared module registration and startup seams.

use crate::config::Config;
use colliculus_core::{
    objects::not_implemented,
    store::{Migration, Store},
};
use cortexkit_role_media::errors::Refusal;

pub fn migrations() -> &'static [Migration] {
    &[]
}

/// Gather each owner's migrations without moving its schema into the startup layer.
pub fn migrate(store: &mut Store) -> colliculus_core::store::StoreResult<()> {
    let migrations: Vec<_> = [
        colliculus_core::objects::migrations(),
        colliculus_core::jobs::migrations(),
        colliculus_core::routing::migrations(),
        colliculus_core::usage::migrations(),
        colliculus_core::context::migrations(),
        colliculus_engines::engine::migrations(),
        colliculus_engines::openai::migrations(),
        colliculus_engines::gemini::migrations(),
        crate::describe::migrations(),
        crate::peers::migrations(),
        crate::vault::migrations(),
        crate::context::migrations(),
        crate::attempt::migrations(),
        migrations(),
    ]
    .into_iter()
    .flatten()
    .copied()
    .collect();
    store.migrate(&migrations)
}

pub async fn startup(_config: Config) -> Result<(), Refusal> {
    Err(not_implemented("service.startup"))
}
