use super::RunnerFake;
use crate::peers::{
    voice_call_delivery::{CallDeliveryPeer, Route, METHOD},
    PeerError, PeerTransport,
};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Mutex;

pub struct CallDeliveryFake {
    route: Mutex<Route>,
    pub wire: RunnerFake,
}

impl CallDeliveryFake {
    pub fn new(route: Route) -> Self {
        Self {
            route: Mutex::new(route),
            wire: RunnerFake::new(),
        }
    }

    pub fn set_route(&self, route: Route) {
        *self.route.lock().unwrap() = route;
    }
}

#[async_trait]
impl CallDeliveryPeer for CallDeliveryFake {
    async fn discover(&self) -> Route {
        self.route.lock().unwrap().clone()
    }

    async fn deliver(&self, module_id: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        assert!(matches!(&*self.route.lock().unwrap(), Route::Coordinate(id) if id == module_id));
        self.wire.call(METHOD, params).await
    }
}
