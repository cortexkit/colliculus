#![cfg(feature = "test-fakes")]

mod harness;

use colliculus_core::objects::Objects;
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
                services.objects = Arc::new(Objects::new(
                    fixtures.store.clone(),
                    Arc::new(fixtures.clock.clone()),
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
fn upload_resumes_at_received() {
    check("upload_resumes_at_received");
}

#[test]
fn upload_gone_after_restart() {
    check("upload_gone_after_restart");
}
