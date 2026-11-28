//! Shared module registration and startup seams.

use crate::config::Config;
use colliculus_core::store::{Migration, Store};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};

mod assembly;
#[cfg(feature = "test-fakes")]
pub mod fake;
mod handler;
mod lifecycle;
mod manifest;
pub(crate) mod routing_transport;
mod sets;
pub use assembly::{assemble, AssemblyInputs};
pub use handler::{Handler, Services};
pub use lifecycle::serve;
pub use manifest::manifest;
pub use sets::{
    EngineSetPublisher, EngineSetSnapshot, EngineSets, LivePublisher, PublishResult,
    UnpricedEngine, UnsupportedPublisher,
};

#[cfg(test)]
mod tests;

fn internal_error(message: &str) -> Refusal {
    Refusal::new(
        "service_unavailable".into(),
        message.into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
    )
}

pub fn migrations() -> &'static [Migration] {
    &[]
}

/// Gather each owner's migrations without moving its schema into the startup layer.
pub fn migrate(store: &mut Store) -> colliculus_core::store::StoreResult<()> {
    let migrations: Vec<_> = [
        colliculus_core::catalog::migrations(),
        colliculus_core::objects::migrations(),
        colliculus_core::jobs::migrations(),
        colliculus_core::routing::migrations(),
        colliculus_core::usage::migrations(),
        colliculus_core::realtime::migrations(),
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

pub async fn startup(config: Config, started_ms: u64) -> Result<(), Refusal> {
    if std::env::args().nth(1).as_deref() == Some("--manifest") {
        println!(
            "{}",
            serde_json::to_string(&manifest()?).map_err(|_| internal_error("manifest encoding"))?
        );
        return Ok(());
    }
    lifecycle::startup(config, started_ms).await
}
mod bus;
