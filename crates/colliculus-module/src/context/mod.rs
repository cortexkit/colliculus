//! Consumer-facing context seam; input peer clients are supplied by module startup.

pub use colliculus_core::context::{ContextService, StubContext};
use colliculus_core::store::Migration;

pub fn migrations() -> &'static [Migration] {
    &[]
}
