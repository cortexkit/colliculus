use super::*;
use std::{num::NonZeroUsize, sync::Arc};

fn lane(limit: usize) -> Lane {
    Lane::new(NonZeroUsize::new(limit).unwrap())
}

#[test]
fn a_full_lane_refuses_until_a_slot_is_dropped() {
    let lane = lane(2);
    let (stream, call) = (lane.acquire().unwrap(), lane.acquire().unwrap());
    assert_eq!(lane.in_use(), 2);
    let refusal = lane.acquire().err().unwrap();
    assert_eq!(refusal.code, "realtime_lane_full");
    assert_eq!(refusal.detail.class, RefusalClass::Transient);
    assert_eq!(refusal.detail.retry_after_ms, Some(5000));
    assert_eq!(lane.in_use(), 2, "a refusal must not take a slot");
    drop(stream);
    let replacement = lane.acquire().unwrap();
    assert!(lane.acquire().is_err());
    drop((call, replacement));
    assert_eq!(lane.in_use(), 0);
}

#[test]
fn concurrent_reservations_cannot_overbook() {
    let lane = lane(4);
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
