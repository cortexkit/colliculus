use std::sync::Arc;

use colliculus_core::catalog::CatalogAnswer;
use colliculus_engines::rows::{compiled_rows, EngineRow};
use serde_json::{Map, Value};

use crate::{
    catalog::{CatalogClient, CatalogSource},
    peers::{PeerError, PeerTransport},
};

pub(in crate::service) const MODEL: &str = "fal-ai/kling-video/v3/pro/image-to-video";

pub(in crate::service) fn row() -> EngineRow {
    compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == MODEL)
        .unwrap()
}

fn capture() -> Value {
    serde_json::from_str(include_str!("kling-catalog.json")).unwrap()
}

pub(in crate::service) fn limits() -> Map<String, Value> {
    capture()["response"]["models"][format!("fal/{MODEL}")]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(key, _)| key.starts_with("limit."))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

struct CapturedCatalog;

#[async_trait::async_trait]
impl PeerTransport for CapturedCatalog {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let capture = capture();
        assert_eq!(method, capture["request"]["name"].as_str().unwrap());
        for (key, value) in capture["request"]["arguments"].as_object().unwrap() {
            assert_eq!(params[key], *value);
        }
        Ok(serde_json::to_vec(&capture["response"]).unwrap())
    }
}

pub(in crate::service) async fn answer() -> CatalogAnswer {
    CatalogClient::new(Arc::new(CapturedCatalog))
        .get("fal", MODEL, &row().rate_keys)
        .await
        .unwrap()
}
