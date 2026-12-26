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
        let catalog = self.0.catalog_list().await.ok()?;
        if listed_module(&catalog, module_id)?.is_some() {
            return Some(true);
        }
        match catalog.get("catalog_complete").and_then(Value::as_bool) {
            Some(true) => Some(false),
            Some(false) => None,
            // Older catalogs could omit stopped modules; the supervisor lists them.
            None => {
                let supervised = self.0.supervisor_list().await.ok()?;
                Some(listed_module(&supervised, module_id)?.is_some())
            }
        }
    }

    async fn declares(&self, module_id: &str, capability: &str) -> bool {
        let Ok(reply) = self.0.catalog_list().await else {
            return false;
        };
        listed_module(&reply, module_id)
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

/// `None` when the list can't be read, `Some(None)` when it hasn't the module.
fn listed_module(reply: &Value, module_id: &str) -> Option<Option<Module>> {
    #[derive(Deserialize)]
    struct ModuleList {
        modules: Vec<Module>,
    }

    let reply = ModuleList::deserialize(reply).ok()?;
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
