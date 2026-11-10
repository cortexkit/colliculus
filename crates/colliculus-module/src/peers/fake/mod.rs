//! Recording peers are opt-in test infrastructure, never part of a default build.

mod inputs;
mod routing;
mod vault;

pub use inputs::{InputCall, RecordingContextInputs};
pub use routing::{FailureObservationBehavior, RoutingPeerFake};
pub use vault::{RecordingVault, VaultCall, VaultListReply, VaultReply, VaultWatchReply};
