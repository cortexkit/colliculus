use colliculus_core::jobs::{EngineBinding, Jobs};
use futures_util::{
    future::{BoxFuture, Shared},
    FutureExt,
};
use std::{
    future::Future,
    sync::{Arc, RwLock},
};

mod peers;
pub(super) use peers::{DaemonPeers, Peers};

pub(super) const CAPABILITY: &str = "image-generate/v1";

pub(super) struct Cancel(Shared<BoxFuture<'static, ()>>);

impl Cancel {
    pub(super) fn new(cancelled: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(cancelled.boxed().shared())
    }

    pub(super) async fn wait(&self) {
        self.0.clone().await
    }
}

pub(super) struct Lane {
    pub jobs: Arc<Jobs>,
    pub bindings: Arc<RwLock<Vec<EngineBinding>>>,
}
