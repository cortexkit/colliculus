//! Describe and manifest registration will share a single engine list.

use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_role_media::{describe::Describe, errors::Refusal};

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub fn describe() -> Result<Describe, Refusal> {
    Err(not_implemented("role.describe"))
}
