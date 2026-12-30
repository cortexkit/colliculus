//! Shared module registration and startup seams.

use colliculus_core::store::{Migration, Store, UpgradeError};
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};

mod assembly;
pub(crate) mod engine_availability;
#[cfg(feature = "test-fakes")]
pub mod fake;
mod handler;
mod image_tool;
mod lifecycle;
mod manifest;
pub(crate) mod media_tools;
pub(crate) mod routing_transport;
mod sets;
#[cfg(feature = "test-fakes")]
/// Build the real assembly with a scripted spending owner at its existing budget boundary.
pub fn assemble_with_budget(
    inputs: AssemblyInputs,
    budget: colliculus_core::budget::Budget,
) -> Result<Services, Refusal> {
    assembly::assemble_with_budget(inputs, budget)
}
#[cfg(feature = "test-fakes")]
pub use assembly::assemble_with_usage_reader;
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
#[cfg(all(test, feature = "test-fakes"))]
pub(crate) use tests::wire::with_budget_refusal;

// Every generation checks the required peers before spending.
pub(crate) const IMAGE_TOOLS_ENABLED: bool = true;

const STARTING: &str = "Starting up";
/// Every start takes a moment. Only one that takes longer than this needs somebody
/// to look at it.
const START_TIME: std::time::Duration = std::time::Duration::from_secs(30);

fn starting_status(waited: std::time::Duration) -> subc_client_rs::HealthStatus {
    if waited < START_TIME {
        subc_client_rs::HealthStatus::Ok
    } else {
        subc_client_rs::HealthStatus::Degraded
    }
}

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
/// A store that a newer version wrote is refused, and nothing in it changes.
pub fn migrate(store: &mut Store) -> Result<(), UpgradeError> {
    store.upgrade(&store_migrations().collect::<Vec<_>>())
}

/// Every migration the running service applies, including those an owner also
/// applies when it starts, so the doctor knows the newest version of each part.
pub(crate) fn store_migrations() -> impl Iterator<Item = Migration> {
    [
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
        media_tools::migrations,
        migrations(),
    ]
    .into_iter()
    .flatten()
    .copied()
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
