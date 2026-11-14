#![cfg(feature = "test-fakes")]

mod harness;

use async_trait::async_trait;
use colliculus_core::{
    jobs::JobService, objects::ObjectService, routing::RoutingService, usage::UsageService,
};
use colliculus_module::{
    context,
    peers::{RoutingClient, RoutingPeer},
    service::Services,
};
use cortexkit_role_media::errors::Refusal;
use cortexkit_role_media_conformance::checks::{run_case, Outcome};
use cortexkit_role_routing::describe::RoleDescribe;
use std::sync::Arc;

// Pack checks need no engines or job workers. Unused operations retain the
// traits' not-implemented refusals rather than fabricating successful answers.
struct Inactive;

#[async_trait]
impl ObjectService for Inactive {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl JobService for Inactive {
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
impl UsageService for Inactive {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}

struct InactiveRouting(RoutingClient);
#[async_trait]
impl RoutingService for InactiveRouting {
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
impl RoutingPeer for InactiveRouting {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        self.0.role_describe().await
    }
}

fn services(fixtures: &harness::Fixtures) -> Services {
    let inactive = Arc::new(Inactive);
    Services {
        calls: None,
        streams: None,
        objects: inactive.clone(),
        jobs: inactive.clone(),
        usage: inactive,
        context: Arc::new(context::with_inputs(
            fixtures.inputs.clone(),
            Arc::new(fixtures.clock.clone()),
            &fixtures.config.read().unwrap(),
        )),
        routing: Arc::new(InactiveRouting(fixtures.routing.read().unwrap().client())),
        clock: Arc::new(fixtures.clock.clone()),
    }
}

fn check(name: &str) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let subject = harness::Harness::with_factory(Arc::new(services))
            .await
            .unwrap();
        let result = run_case(&subject, name).await;
        subject.shutdown().await.unwrap();
        assert_eq!(result, Outcome::Passed);
    });
}

#[test]
fn context_pack_admission() {
    check("context_pack_admission");
}

#[test]
fn context_pack_if_version() {
    check("context_pack_if_version");
}
