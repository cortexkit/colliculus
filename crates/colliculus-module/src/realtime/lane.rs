use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};

struct Inner {
    limit: NonZeroUsize,
    in_use: Mutex<usize>,
}

/// All live-media work shares this capacity; acquiring never waits or queues.
#[derive(Clone)]
pub struct Lane(Arc<Inner>);

impl Lane {
    pub fn new(limit: NonZeroUsize) -> Self {
        Self(Arc::new(Inner {
            limit,
            in_use: Mutex::new(0),
        }))
    }

    pub fn limit(&self) -> usize {
        self.0.limit.get()
    }

    pub fn in_use(&self) -> usize {
        *self.0.in_use.lock().unwrap()
    }

    pub(super) fn check_room(&self) -> Result<(), Refusal> {
        self.check_used(self.in_use())
    }

    fn check_used(&self, in_use: usize) -> Result<(), Refusal> {
        if in_use >= self.limit() {
            return Err(Refusal::new(
                "realtime_lane_full".into(),
                "Realtime lane is full".into(),
                RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5000),
            ));
        }
        Ok(())
    }

    /// Reserve during setup. The slot is free again when the permit is dropped, on
    /// a setup failure or at the end of the call or stream.
    pub fn acquire(&self) -> Result<Permit, Refusal> {
        let mut in_use = self.0.in_use.lock().unwrap();
        self.check_used(*in_use)?;
        *in_use += 1;
        Ok(Permit(self.clone()))
    }
}

/// One slot of the shared capacity, for as long as it is held.
pub struct Permit(Lane);

impl Drop for Permit {
    fn drop(&mut self) {
        *self.0 .0.in_use.lock().unwrap() -= 1;
    }
}
