use super::*;
use cortexkit_role_budget::Limits;
use serde_json::json;
use tokio::time::{advance, Duration, Instant};

#[tokio::test(start_paused = true)]
async fn spend_unsettled_clamps_the_pause_and_keeps_the_question() {
    for (reply, ms) in [
        // The budget contract's wait vectors, with and without a retry hint.
        (json!({"decision":"wait","retry_after_ms":1500}), 1_500),
        (json!({"decision":"wait"}), 1_000),
        (json!({"decision":"wait","retry_after_ms":0}), 250),
        (json!({"decision":"wait","retry_after_ms":100}), 250),
        (json!({"decision":"wait","retry_after_ms":60000}), 5_000),
        (json!({"decision":"wait","retry_after_ms":"unknown"}), 1_000),
    ] {
        let fake = Fake::new([
            Answer::Raw(json!({"result":reply})),
            Verdict::allow_with_hold("checked-hold", 60_000).into(),
        ]);
        let client = fake.client();
        let started = Instant::now();
        assert_eq!(
            client.check(priced("fixture-question")).await.unwrap(),
            Approval::Allowed(Some(Hold::legacy("checked-hold")))
        );
        assert_eq!(started.elapsed(), Duration::from_millis(ms));
        let asked = fake.asked();
        assert_eq!(asked.len(), 2);
        assert_eq!(asked[0], asked[1]);
    }
}

struct ChangingOwner {
    missing: AtomicBool,
    checks: Mutex<Vec<VerdictRequest>>,
}

#[async_trait]
impl Owner for ChangingOwner {
    async fn limits_catalog(&self) -> Option<CatalogStatus> {
        let running = !self.missing.load(Ordering::SeqCst);
        Some(CatalogStatus {
            has_provider: running,
            complete: Some(true),
            running,
            no_enabled_owner: !running,
        })
    }

    async fn verdict(
        &self,
        request: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<LimitVerdict<Verdict>, Unanswered> {
        let mut checks = self.checks.lock().unwrap();
        let first = !checks.contains(&request);
        checks.push(request.clone());
        if request.request_id == "fixture-no-limits" {
            return Ok(LimitVerdict {
                word: Some(Some(Limits::None)),
                ..LimitVerdict::legacy(Verdict::allow())
            });
        }
        if self.missing.load(Ordering::SeqCst) {
            return Err(Unanswered::NotInstalled);
        }
        if first {
            Ok(LimitVerdict {
                word: Some(None),
                ..LimitVerdict::legacy(Verdict::wait(5_000))
            })
        } else {
            Err(Unanswered::Unavailable)
        }
    }

    async fn release(
        &self,
        _: &Hold,
        _: colliculus_core::budget::ReleaseUse,
    ) -> Result<ReleaseReply, Unanswered> {
        panic!("a wait must not create a hold")
    }
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_survives_silence_a_new_no_limits_word_and_owner_removal() {
    let owner = Arc::new(ChangingOwner {
        missing: AtomicBool::new(false),
        checks: Mutex::default(),
    });
    let client = Budget::new(owner.clone());
    let started = Instant::now();
    let worker = tokio::spawn({
        let client = client.clone();
        async move { client.check(priced("fixture-waiting")).await }
    });
    tokio::task::yield_now().await;
    assert_eq!(owner.checks.lock().unwrap().len(), 1);
    advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    assert_eq!(owner.checks.lock().unwrap().len(), 2);
    assert!(!worker.is_finished(), "the owner didn't answer the repeat");
    client.check(priced("fixture-no-limits")).await.unwrap();
    owner.missing.store(true, Ordering::SeqCst);
    client.catalog_changed().await;
    tokio::task::yield_now().await;
    assert_eq!(
        owner.checks.lock().unwrap().len(),
        4,
        "removal woke the pause"
    );
    assert!(matches!(
        worker.await.unwrap(),
        Err(CheckRefusal::SpendingUnsettled)
    ));
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    let checks = owner.checks.lock().unwrap();
    assert!(checks
        .iter()
        .filter(|check| check.request_id == "fixture-waiting")
        .all(|check| check == &checks[0]));
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_after_silence_does_not_move_the_earlier_deadline_or_approve_a_card() {
    let fake = Fake::new([Answer::Absent, Verdict::wait(5_000).into()])
        .with_limits()
        .stays_away();
    let client = fake.client();
    let started = Instant::now();
    let error = client
        .check_until(
            priced("fixture-open-card"),
            Some(colliculus_core::budget::LEGACY_OWNER),
            started + Duration::from_secs(3),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, CheckRefusal::SpendingUnsettled));
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    let asked = fake.asked();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0], asked[1]);
    assert!(fake.releases.lock().unwrap().is_empty());
}
