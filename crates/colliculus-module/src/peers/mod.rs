//! Peer injection boundary; live clients and recording fakes are installed at startup.

pub use colliculus_core::routing::{RoutingService, StubRouting};
use colliculus_core::{objects::not_implemented, store::Migration};
pub use cortexkit_claustrum_client::CredentialResolver;
use cortexkit_role_media::errors::Refusal;

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub async fn startup() -> Result<(), Refusal> {
    Err(not_implemented("peers.startup"))
}
