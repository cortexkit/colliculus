//! Shared module registration and startup seams.

use colliculus_core::store::{Migration, Store};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};

mod assembly;
#[cfg(feature = "test-fakes")]
pub mod fake;
mod handler;
mod image_tool;
mod lifecycle;
mod manifest;
// The tool dispatcher has not been wired to these helpers yet.
#[allow(dead_code)]
pub(crate) mod media_tools;
pub(crate) mod routing_transport;
mod sets;
#[cfg(all(test, feature = "test-fakes"))]
pub(crate) use assembly::assemble_with_budget;
pub use assembly::{assemble, AssemblyInputs};
pub use handler::{Handler, Services, DESKTOP_APP_READER};
pub use lifecycle::serve;
pub use manifest::manifest;
pub use sets::{
    EngineSetPublisher, EngineSetSnapshot, EngineSets, LivePublisher, PublishResult,
    UnpricedEngine, UnsupportedPublisher,
};

#[cfg(test)]
mod tests;

// Image generation for Alfonsos. Each call still checks at run time that
// routing, prefrontal and Cingulate advertise the scoped access it needs, and
// refuses before spending if one doesn't.
pub(crate) const IMAGE_TOOLS_ENABLED: bool = true;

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

pub async fn startup(started_ms: u64) -> Result<(), Refusal> {
    if std::env::args().nth(1).as_deref() == Some("--manifest") {
        println!(
            "{}",
            serde_json::to_string(&manifest()?).map_err(|_| internal_error("manifest encoding"))?
        );
        return Ok(());
    }
    lifecycle::startup(started_ms).await
}
mod bus;
