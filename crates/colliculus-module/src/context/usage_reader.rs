use crate::peers::UsageCatalogInputs;
use async_trait::async_trait;
use colliculus_core::usage::UsageReaderPresence;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashSet, sync::Arc};

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

pub(crate) struct UsageReaderCatalog(pub(crate) Arc<dyn UsageCatalogInputs>);

#[async_trait]
impl UsageReaderPresence for UsageReaderCatalog {
    async fn is_installed(&self, module_id: &str) -> Option<bool> {
        if listed_module(self.0.catalog_list().await.ok()?, module_id)?.is_some() {
            return Some(true);
        }
        // Not every daemon's catalog lists stopped modules. The supervisor always
        // lists them, disabled ones too, so only a miss in both proves absence.
        Some(listed_module(self.0.supervisor_list().await.ok()?, module_id)?.is_some())
    }

    async fn declares(&self, module_id: &str, capability: &str) -> bool {
        let Ok(reply) = self.0.catalog_list().await else {
            return false;
        };
        listed_module(reply, module_id)
            .flatten()
            .is_some_and(|module| {
                module
                    .provides
                    .iter()
                    .any(|provided| provided == capability)
            })
    }
}

#[derive(Deserialize)]
struct Module {
    module_id: String,
    #[serde(default)]
    provides: Vec<String>,
}

fn listed_module(reply: Value, module_id: &str) -> Option<Option<Module>> {
    #[derive(Deserialize)]
    struct ModuleList {
        modules: Vec<Module>,
    }

    let reply: ModuleList = serde_json::from_value(reply).ok()?;
    let mut ids = HashSet::new();
    for module in &reply.modules {
        let id = module.module_id.as_str();
        if id.is_empty() || id.trim() != id || !ids.insert(id) {
            return None;
        }
    }
    Some(
        reply
            .modules
            .into_iter()
            .find(|module| module.module_id == module_id),
    )
}
