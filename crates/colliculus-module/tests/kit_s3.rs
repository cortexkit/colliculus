#![cfg(feature = "test-fakes")]

mod harness;

use colliculus_core::{
    jobs::{Jobs, LaneOptions},
    objects::Objects,
};
use cortexkit_role_media_conformance::checks::{run_case, Outcome};
use std::sync::Arc;

fn check(name: &str) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let subject = harness::Harness::with_factory(Arc::new(|fixtures| {
                let mut services = harness::empty_services(fixtures);
                let config = fixtures.config.read().unwrap();
                services.objects = Arc::new(Objects::new(
                    fixtures.store.clone(),
                    Arc::new(fixtures.clock.clone()),
                ));
                services.jobs = Arc::new(Jobs::new(
                    fixtures.store.clone(),
                    Arc::new(fixtures.clock.clone()),
                    fixtures.catalog.read().unwrap().facts.engines.clone(),
                    LaneOptions {
                        transcribe_concurrency: config.transcribe_concurrency,
                        queue_depth: config.queue_depth,
                        queue_full_retry_ms: config.queue_full_retry_ms,
                        interactive_max_s: config.interactive_max_s,
                        provider_rate_per_min: config.provider_rate_per_min.clone(),
                        privacy: config.privacy.clone().into(),
                    },
                    services.objects.clone(),
                    services.routing.clone(),
                    None,
                ));
                services
            }))
            .await
            .unwrap();
            let outcome = run_case(&subject, name).await;
            subject.shutdown().await.unwrap();
            assert_eq!(outcome, Outcome::Passed);
        });
}

#[test]
fn remote_submit_requires_decision() {
    check("remote_submit_requires_decision");
}

#[test]
fn client_job_id_bounds() {
    check("client_job_id_bounds");
}
