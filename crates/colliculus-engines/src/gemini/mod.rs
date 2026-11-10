//! Gemini adapter seam, with an injectable endpoint for HTTP fixture tests.

use crate::engine::Engine;
use colliculus_core::store::Migration;

pub fn migrations() -> &'static [Migration] {
    &[]
}

pub struct Gemini {
    pub base_url: String,
}

impl Gemini {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
        }
    }
}

impl Engine for Gemini {}
