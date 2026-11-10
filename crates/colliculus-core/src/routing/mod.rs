//! Admission, renewal and observation delivery boundary.

use crate::{objects::not_implemented, store::Migration};
use async_trait::async_trait;
use cortexkit_role_media::errors::Refusal;
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    observe::{AccountObserveAnswer, AccountObserveRequest},
};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait RoutingService: Send + Sync {
    async fn account_for(&self, _request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        Err(not_implemented("route.account_for"))
    }
    async fn account_observe(
        &self,
        _request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        Err(not_implemented("route.account_observe"))
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Err(not_implemented("routing.startup"))
    }
    async fn settle(&self) -> Result<(), Refusal> {
        Err(not_implemented("routing.settle"))
    }
}

#[derive(Default)]
pub struct StubRouting;
impl RoutingService for StubRouting {}
