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
        if lists_module(&catalog, module_id)? {
            return Some(true);
        }
        match catalog.get("catalog_complete").and_then(Value::as_bool) {
            Some(true) => Some(false),
            Some(false) => None,
            // Older catalogs could omit stopped modules; the supervisor lists them.
            None => lists_module(&self.0.supervisor_list().await.ok()?, module_id),
        }
    }
}

fn lists_module(reply: &Value, module_id: &str) -> Option<bool> {
    #[derive(Deserialize)]
    struct ModuleList {
        modules: Vec<Module>,
    }

    #[derive(Deserialize)]
    struct Module {
        module_id: String,
    }

    let reply = ModuleList::deserialize(reply).ok()?;
    let mut ids = HashSet::new();
    for module in &reply.modules {
        let id = module.module_id.as_str();
        if id.is_empty() || id.trim() != id || !ids.insert(id) {
            return None;
        }
    }
    Some(ids.contains(module_id))
}
