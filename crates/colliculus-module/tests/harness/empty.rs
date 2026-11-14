//! Empty instances support discovery checks without pretending unfinished services work.

use super::*;
use colliculus_core::{
    context::ContextService, jobs::JobService, objects::ObjectService, routing::RoutingService,
    usage::UsageService,
};
use colliculus_module::peers::{RoutingClient, RoutingPeer};
use cortexkit_role_routing::{
    account::{AccountForAnswer, AccountForRequest},
    describe::RoleDescribe,
    observe::{AccountObserveAnswer, AccountObserveRequest},
};

struct EmptyServices {
    access: Arc<RwLock<Access>>,
    packs: Arc<RwLock<Packs>>,
}

// There is no job scheduler, accounting worker or background task in this empty assembly.
// All wire operations keep their service traits' explicit not-implemented refusals.
#[async_trait]
impl ObjectService for EmptyServices {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl JobService for EmptyServices {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn settle(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl UsageService for EmptyServices {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl ContextService for EmptyServices {
    async fn configure_principals(
        &self,
        owners: BTreeMap<String, String>,
        readers: BTreeMap<String, Vec<String>>,
    ) -> Result<(), Refusal> {
        *self.access.write().unwrap() = (owners, readers);
        Ok(())
    }
    async fn configure_pack(&self, agent: &str, purpose: &str, pack: Value) -> Result<(), Refusal> {
        self.packs
            .write()
            .unwrap()
            .insert((agent.into(), purpose.into()), pack);
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}

struct EmptyRouting(RoutingClient);

#[async_trait]
impl RoutingService for EmptyRouting {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.0.account_for(request).await
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        self.0.account_observe(request).await
    }
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn settle(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl RoutingPeer for EmptyRouting {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        self.0.role_describe().await
    }
}

pub(super) fn services(fixtures: &Fixtures) -> Services {
    let empty = Arc::new(EmptyServices {
        access: fixtures.access.clone(),
        packs: fixtures.packs.clone(),
    });
    Services {
        calls: None,
        objects: empty.clone(),
        streams: None,
        jobs: empty.clone(),
        usage: empty.clone(),
        context: empty,
        routing: Arc::new(EmptyRouting(fixtures.routing.read().unwrap().client())),
        clock: Arc::new(fixtures.clock.clone()),
    }
}
