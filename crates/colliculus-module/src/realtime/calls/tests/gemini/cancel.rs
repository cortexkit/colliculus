use super::{
    super::*,
    binding::{binding, mint, CleanupFixture, BASE, INTERACTION},
};
use colliculus_core::realtime::GeminiPendingEnd;
use colliculus_engines::engine::ClassifiedOutcome as Outcome;
use colliculus_engines::gemini_live::{
    CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, MintedPass,
    PassLifetime, RevokeId,
};
use std::collections::VecDeque;

const ANCHOR: u64 = 2_000;
const RETRY: u64 = 30_000;
const WINDOW: u64 = 3_600_000;

#[derive(Clone)]
enum Reply {
    Busy,
    Cancelled,
    Refused,
    Fails(Outcome),
    Hangs,
}

pub(super) struct Vendor {
    clock: Arc<TestClock>,
    reply: Mutex<Reply>,
    calls: Mutex<Vec<u64>>,
    pub revokes: Mutex<Vec<u8>>,
    /// How the next revokes fail; without one they succeed.
    revoke_failures: Mutex<VecDeque<EngineFailure>>,
}

fn failure() -> EngineFailure {
    EngineFailure::Passthrough(outcome::refusal(permanent("refused")))
}

fn trouble(outcome: Outcome) -> EngineFailure {
    EngineFailure::Classified {
        outcome,
        message: "invented trouble".into(),
        provider_code: None,
        retry_after_ms: None,
    }
}

fn check(request: InteractionRequest<'_>) {
    assert_eq!(request.interaction_id, INTERACTION);
    assert_eq!(request.base_url, BASE);
    assert_eq!(request.credential.auth.header, "X-Invented-Original");
}

impl Vendor {
    pub(super) fn new(clock: Arc<TestClock>) -> Self {
        Self {
            clock,
            reply: Mutex::new(Reply::Cancelled),
            calls: Mutex::default(),
            revokes: Mutex::default(),
            revoke_failures: Mutex::default(),
        }
    }
}

#[async_trait]
impl GeminiLiveEngine for Vendor {
    async fn create(&self, _: CreateRequest<'_>) -> Result<String, CreateError> {
        panic!("cleanup cannot create an interaction")
    }

    async fn mint(
        &self,
        _: InteractionRequest<'_>,
        _: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        panic!("cleanup cannot mint a pass")
    }

    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        suffix: &RevokeId,
    ) -> Result<(), EngineFailure> {
        check(request);
        self.revokes
            .lock()
            .unwrap()
            .push(suffix.expose().as_bytes()[0]);
        let failure = self.revoke_failures.lock().unwrap().pop_front();
        failure.map_or(Ok(()), Err)
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        check(request);
        self.calls.lock().unwrap().push(self.clock.now_ms());
        let reply = self.reply.lock().unwrap().clone();
        match reply {
            Reply::Busy => Ok(CancelOutcome::Busy),
            Reply::Cancelled => Ok(CancelOutcome::Cancelled),
            Reply::Refused => Err(failure()),
            Reply::Fails(outcome) => Err(trouble(outcome)),
            Reply::Hangs => std::future::pending().await,
        }
    }
}

async fn tick(f: &CleanupFixture, now: u64) {
    let delta = now - f.f.calls.now();
    f.f.set(now);
    tokio::time::advance(Duration::from_millis(delta)).await;
    tokio::task::yield_now().await;
}

fn start(f: &CleanupFixture, record: &Record, engine: Arc<Vendor>) {
    f.f.set(ANCHOR);
    let mut slot = Some(f.f.lane.acquire().unwrap());
    f.f.calls
        .end_gemini_pending(
            &record.usage.record_id,
            GeminiPendingEnd::AdmissionLapsed,
            None,
            &mut slot,
            None,
            Some(engine),
        )
        .unwrap();
    assert!(slot.is_none());
    assert!(f.f.lane.acquire().is_ok());
}

#[tokio::test(start_paused = true)]
async fn gemini_busy_cancel_does_not_block_teardown_and_resumes_after_restart() {
    let f = CleanupFixture::new();
    let vendor = Arc::new(Vendor::new(f.f.peers.now.clone()));
    *vendor.reply.lock().unwrap() = Reply::Busy;
    *vendor.revoke_failures.lock().unwrap() = [trouble(Outcome::Unavailable)].into();
    f.f.peers.finish.refused.store(1, Ordering::SeqCst);
    let pending =
        f.interaction(&f.pending(Some(colliculus_core::budget::Hold::legacy("original-hold"))));
    mint(&f, &pending, "a", 59_100, 60_000);
    mint(&f, &pending, "b", 60_200, 61_000);
    start(&f, &pending, vendor.clone());
    until(|| {
        binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + RETRY
            && binding(&f.row()).passes.len() == 1
            && binding(&f.row()).hold_id.is_none()
    })
    .await;
    assert_eq!(vendor.revokes.lock().unwrap().as_slice(), [b'a', b'b']);
    assert_eq!(f.f.releases(), 1);
    assert!(
        f.runner.calls().is_empty(),
        "a refused release cannot end the fork"
    );
    assert_eq!(f.budget.releases.lock().unwrap().len(), 1);
    tick(&f, ANCHOR + 100).await;
    until(|| f.row().forks.is_empty()).await;
    assert_eq!(f.f.releases(), 2);
    assert_eq!(f.runner.calls().len(), 1);

    f.f.calls.shutdown().await;
    let restarted = f.restart();
    let recovered = restarted.store.recover(restarted.now()).unwrap();
    restarted
        .recover_gemini_pending(recovered.into_iter().next().unwrap(), Some(vendor.clone()))
        .unwrap();
    until(|| binding(&f.row()).passes.is_empty()).await;
    assert_eq!(
        vendor.revokes.lock().unwrap().as_slice(),
        [b'a', b'b', b'a']
    );
    tick(&f, ANCHOR + RETRY - 1).await;
    assert_eq!(vendor.calls.lock().unwrap().as_slice(), [ANCHOR]);
    tick(&f, ANCHOR + RETRY).await;
    until(|| binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + 2 * RETRY).await;
    assert_eq!(
        vendor.calls.lock().unwrap().as_slice(),
        [ANCHOR, ANCHOR + RETRY]
    );

    for step in 2..=11 {
        tick(&f, ANCHOR + step * RETRY).await;
        until(|| {
            binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + (step + 1) * RETRY
        })
        .await;
    }
    assert_eq!(binding(&f.row()).cancel.unwrap().window_start_ms, ANCHOR);
    *vendor.reply.lock().unwrap() = Reply::Cancelled;
    tick(&f, ANCHOR + 12 * RETRY).await;
    until(|| !f.row().cleanup_pending).await;
    assert_eq!(
        vendor.calls.lock().unwrap().last(),
        Some(&(ANCHOR + 12 * RETRY))
    );
    assert_eq!(
        binding(&f.row()).end_reason,
        Some(GeminiPendingEnd::AdmissionLapsed)
    );
    assert_eq!(f.f.releases(), 2);
    assert_eq!(f.runner.calls().len(), 1);
    assert_eq!(f.budget.releases.lock().unwrap().len(), 1);
    restarted.shutdown().await;
    assert!(f
        .restart()
        .store
        .recover(restarted.now())
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn gemini_busy_cancel_window_does_not_reset_and_never_attempts_at_cutoff() {
    let f = CleanupFixture::new();
    let vendor = Arc::new(Vendor::new(f.f.peers.now.clone()));
    *vendor.reply.lock().unwrap() = Reply::Busy;
    let pending = f.interaction(&f.pending(None));
    start(&f, &pending, vendor.clone());
    until(|| {
        f.row().forks.is_empty()
            && binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + RETRY
    })
    .await;
    f.f.calls.shutdown().await;

    f.f.set(ANCHOR + WINDOW - RETRY);
    let restarted = f.restart();
    let recovered = restarted.store.recover(restarted.now()).unwrap();
    restarted
        .recover_gemini_pending(recovered.into_iter().next().unwrap(), Some(vendor.clone()))
        .unwrap();
    until(|| binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + WINDOW).await;
    tick(&f, ANCHOR + WINDOW).await;
    until(|| !f.row().cleanup_pending).await;
    assert_eq!(
        vendor.calls.lock().unwrap().as_slice(),
        [ANCHOR, ANCHOR + WINDOW - RETRY]
    );
    restarted.shutdown().await;
    assert!(f
        .restart()
        .store
        .recover(restarted.now())
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn gemini_non_busy_cancel_refusal_clears_the_duty() {
    let f = CleanupFixture::new();
    let vendor = Arc::new(Vendor::new(f.f.peers.now.clone()));
    *vendor.reply.lock().unwrap() = Reply::Refused;
    let pending = f.interaction(&f.pending(None));
    start(&f, &pending, vendor.clone());
    until(|| !f.row().cleanup_pending).await;
    tick(&f, ANCHOR + RETRY).await;
    assert_eq!(vendor.calls.lock().unwrap().as_slice(), [ANCHOR]);
    assert!(binding(&f.row()).cancel.is_none());
    f.f.calls.shutdown().await;
    assert!(f
        .restart()
        .store
        .recover(f.f.calls.now())
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn gemini_cancel_is_tried_again_after_anything_but_a_clear_refusal() {
    for (reply, key_locked) in [
        (Reply::Fails(Outcome::Unavailable), false),
        (Reply::Fails(Outcome::RateLimited), false),
        (Reply::Fails(Outcome::MalformedReply), false),
        (Reply::Hangs, false),
        (Reply::Cancelled, true),
    ] {
        let f = CleanupFixture::new();
        let vendor = Arc::new(Vendor::new(f.f.peers.now.clone()));
        *vendor.reply.lock().unwrap() = reply;
        f.vault_locked.store(key_locked, Ordering::SeqCst);
        let pending = f.interaction(&f.pending(None));
        start(&f, &pending, vendor.clone());
        until(|| {
            f.row().forks.is_empty()
                && binding(&f.row()).cancel.unwrap().next_attempt_at_ms == ANCHOR + RETRY
        })
        .await;
        assert_eq!(binding(&f.row()).cancel.unwrap().window_start_ms, ANCHOR);
        let mut attempts = if key_locked { vec![] } else { vec![ANCHOR] };
        assert_eq!(*vendor.calls.lock().unwrap(), attempts);

        *vendor.reply.lock().unwrap() = Reply::Cancelled;
        f.vault_locked.store(false, Ordering::SeqCst);
        tick(&f, ANCHOR + RETRY).await;
        until(|| !f.row().cleanup_pending).await;
        attempts.push(ANCHOR + RETRY);
        assert_eq!(*vendor.calls.lock().unwrap(), attempts);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_revoke_is_tried_until_it_gets_through_is_refused_or_the_pass_has_expired() {
    const EXPIRES: u64 = ANCHOR + 2 * RETRY + 500;
    let unavailable = || trouble(Outcome::Unavailable);
    for (failures, attempts) in [
        (vec![unavailable(), unavailable()], 3),
        (vec![unavailable(), unavailable(), unavailable()], 3),
        (vec![trouble(Outcome::Refused)], 1),
    ] {
        let f = CleanupFixture::new();
        let vendor = Arc::new(Vendor::new(f.f.peers.now.clone()));
        *vendor.revoke_failures.lock().unwrap() = failures.into();
        let pending = f.interaction(&f.pending(None));
        mint(&f, &pending, "a", EXPIRES, EXPIRES);
        start(&f, &pending, vendor.clone());
        let tried = || vendor.revokes.lock().unwrap().len();
        for attempt in 1..=attempts {
            tick(&f, ANCHOR + (attempt as u64 - 1) * RETRY).await;
            until(|| tried() == attempt).await;
        }
        tick(&f, EXPIRES).await;
        until(|| !f.row().cleanup_pending).await;
        assert!(binding(&f.row()).passes.is_empty());
        assert_eq!(tried(), attempts);
        f.f.calls.shutdown().await;
    }
}
