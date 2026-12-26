//! Recording peers are opt-in test infrastructure, never part of a default build.

mod inputs;
mod local_speech;
mod routing;
mod runner;
mod vault;
mod voice_call_delivery;

pub use inputs::{InputCall, RecordingContextInputs};
pub use local_speech::{LocalAiFake, LocalJob};
pub use routing::{FailureObservationBehavior, RoutingPeerFake};
pub use runner::{RunnerCall, RunnerFake, RunnerReply};
pub use vault::{RecordingVault, VaultCall, VaultListReply, VaultReply, VaultWatchReply};
pub use voice_call_delivery::CallDeliveryFake;
pub mod bus;
