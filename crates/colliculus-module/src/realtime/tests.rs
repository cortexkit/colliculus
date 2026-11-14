use super::*;
use colliculus_core::clock::Clock;
use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

#[derive(Default)]
struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn lane(limit: usize) -> (Lane, Arc<TestClock>) {
    let clock = Arc::new(TestClock::default());
    (
        Lane::new(NonZeroUsize::new(limit).unwrap(), clock.clone()),
        clock,
    )
}

#[test]
fn streams_calls_and_unexpired_tokens_share_one_limit() {
    let (lane, clock) = lane(3);
    let stream = lane.acquire().unwrap();
    let token = lane.acquire().unwrap().into_token(60_000).unwrap();
    let attaching = lane.acquire().unwrap().into_token(1_000).unwrap();
    attaching.begin_attach().unwrap();
    let call = attaching.into_call().ok().unwrap();
    assert_eq!(lane.in_use(), 3);
    let refusal = lane.acquire().err().unwrap();
    assert_eq!(refusal.code, "realtime_lane_full");
    assert_eq!(refusal.detail.class, RefusalClass::Transient);
    assert_eq!(refusal.detail.retry_after_ms, Some(5000));
    clock.0.store(60_000, Ordering::SeqCst);
    assert_eq!(lane.in_use(), 2);
    let replacement = lane.acquire().unwrap();
    drop(token);
    assert_eq!(
        lane.in_use(),
        3,
        "dropping an expired token cannot free another slot"
    );
    drop((stream, call, replacement));
    assert_eq!(lane.in_use(), 0);
}

#[test]
fn in_time_attaches_keep_one_slot_until_confirmation_or_last_failure() {
    let (lane, clock) = lane(1);
    let token = lane.acquire().unwrap().into_token(1_000).unwrap();
    token.begin_attach().unwrap();
    token.begin_attach().unwrap();
    clock.0.store(1_001, Ordering::SeqCst);
    assert_eq!(lane.in_use(), 1);
    assert_eq!(
        token.begin_attach().unwrap_err().code,
        "token_call_mismatch"
    );
    token.finish_unconfirmed_attach();
    assert_eq!(lane.in_use(), 1);
    let call = token.into_call().ok().unwrap();
    assert_eq!(
        lane.in_use(),
        1,
        "attach transfers capacity without reacquiring"
    );
    drop(call);
    assert_eq!(lane.in_use(), 0);

    let token = lane.acquire().unwrap().into_token(2_000).unwrap();
    token.begin_attach().unwrap();
    token.begin_attach().unwrap();
    clock.0.store(2_000, Ordering::SeqCst);
    token.finish_unconfirmed_attach();
    assert_eq!(lane.in_use(), 1);
    token.finish_unconfirmed_attach();
    assert_eq!(lane.in_use(), 0);
    assert_eq!(token.into_call().err().unwrap().code, "token_call_mismatch");
}

#[test]
fn setup_failure_and_unattached_expiry_free_capacity_without_health_polling() {
    let (lane, clock) = lane(1);
    drop(lane.acquire().unwrap());
    let token = lane.acquire().unwrap().into_token(10).unwrap();
    clock.0.store(10, Ordering::SeqCst);
    assert_eq!(
        token.begin_attach().unwrap_err().code,
        "token_call_mismatch"
    );
    let replacement = lane.acquire().unwrap();
    drop(token);
    assert!(lane.acquire().is_err());
    drop(replacement);
    assert!(lane.acquire().is_ok());
}

#[test]
fn concurrent_reservations_cannot_overbook() {
    let (lane, _) = lane(4);
    std::thread::scope(|scope| {
        let barrier = Arc::new(std::sync::Barrier::new(12));
        let tasks: Vec<_> = (0..12)
            .map(|_| {
                let lane = lane.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    let permit = lane.acquire();
                    barrier.wait();
                    permit
                })
            })
            .collect();
        let permits: Vec<_> = tasks.into_iter().map(|task| task.join().unwrap()).collect();
        assert_eq!(permits.iter().filter(|permit| permit.is_ok()).count(), 4);
        assert_eq!(lane.in_use(), 4);
    });
    assert_eq!(lane.in_use(), 0);
}
