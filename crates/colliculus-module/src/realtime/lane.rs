use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use colliculus_core::clock::Clock;
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};

#[derive(Clone, Copy)]
enum Occupant {
    Stream,
    Token { expires_at_ms: u64, attaches: usize },
    Call,
}

#[derive(Default)]
struct State {
    next: u64,
    occupants: BTreeMap<u64, Occupant>,
}

impl State {
    fn expire(&mut self, now_ms: u64) {
        self.occupants.retain(|_, occupant| {
            !matches!(occupant,
            Occupant::Token { expires_at_ms, attaches: 0 } if *expires_at_ms <= now_ms)
        });
    }
}

struct Inner {
    limit: NonZeroUsize,
    clock: Arc<dyn Clock>,
    state: Mutex<State>,
}

/// All live-media work shares this capacity; acquiring never waits or queues.
#[derive(Clone)]
pub struct Lane(Arc<Inner>);

impl Lane {
    pub fn new(limit: NonZeroUsize, clock: Arc<dyn Clock>) -> Self {
        Self(Arc::new(Inner {
            limit,
            clock,
            state: Mutex::default(),
        }))
    }

    pub fn limit(&self) -> usize {
        self.0.limit.get()
    }

    pub fn in_use(&self) -> usize {
        let mut state = self.0.state.lock().unwrap();
        state.expire(self.0.clock.now_ms());
        state.occupants.len()
    }

    /// Reserve during setup. Drop the permit on every setup failure or stream end.
    pub fn acquire(&self) -> Result<Permit, Refusal> {
        let mut state = self.0.state.lock().unwrap();
        state.expire(self.0.clock.now_ms());
        if state.occupants.len() >= self.limit() {
            return Err(Refusal::new(
                "realtime_lane_full".into(),
                "Realtime lane is full".into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
            ));
        }
        state.next = state
            .next
            .checked_add(1)
            .expect("lane permit ids exhausted");
        let id = state.next;
        state.occupants.insert(id, Occupant::Stream);
        Ok(Permit {
            lane: self.clone(),
            id,
        })
    }
}

/// One non-cloneable slot moves from setup to token to attached call, never reacquired.
/// The runtime owns admission release and expiry timers; this type only counts capacity.
pub struct Permit {
    lane: Lane,
    id: u64,
}

impl Permit {
    /// Set only after mint succeeds; an expired token no longer occupies the lane.
    pub fn into_token(self, expires_at_ms: u64) -> Result<Self, Refusal> {
        {
            let mut state = self.lane.0.state.lock().unwrap();
            match state.occupants.get_mut(&self.id) {
                Some(occupant @ Occupant::Stream) => {
                    *occupant = Occupant::Token {
                        expires_at_ms,
                        attaches: 0,
                    }
                }
                _ => return Err(super::permanent("token_call_mismatch")),
            }
            state.expire(self.lane.0.clock.now_ms());
        }
        Ok(self)
    }

    /// An in-time attach, even while queued, holds the token beyond its expiry.
    pub fn begin_attach(&self) -> Result<(), Refusal> {
        let mut state = self.lane.0.state.lock().unwrap();
        let now = self.lane.0.clock.now_ms();
        state.expire(now);
        match state.occupants.get_mut(&self.id) {
            Some(Occupant::Token {
                expires_at_ms,
                attaches,
            }) if now < *expires_at_ms => {
                *attaches += 1;
                Ok(())
            }
            _ => Err(super::permanent("token_call_mismatch")),
        }
    }

    /// A failed binding check leaves any other in-time attaches holding the same slot.
    pub fn finish_unconfirmed_attach(&self) {
        let mut state = self.lane.0.state.lock().unwrap();
        if let Some(Occupant::Token { attaches, .. }) = state.occupants.get_mut(&self.id) {
            *attaches = attaches.checked_sub(1).expect("attach was not begun");
        }
        state.expire(self.lane.0.clock.now_ms());
    }

    /// Confirmation spends the token while retaining its slot until the call ends.
    pub fn into_call(self) -> Result<Self, Refusal> {
        {
            let mut state = self.lane.0.state.lock().unwrap();
            match state.occupants.get_mut(&self.id) {
                Some(occupant @ Occupant::Token { attaches: 1.., .. }) => {
                    *occupant = Occupant::Call
                }
                _ => return Err(super::permanent("token_call_mismatch")),
            }
        }
        Ok(self)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.lane.0.state.lock().unwrap().occupants.remove(&self.id);
    }
}
