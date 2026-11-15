use cortexkit_role_media::errors::Refusal;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub(crate) struct Script {
    pub refused: AtomicUsize,
    pub timed_out: AtomicUsize,
    pub acknowledged: AtomicUsize,
}

impl Script {
    pub async fn observe(&self) -> Result<(), Refusal> {
        if take(&self.refused) {
            return Err(crate::realtime::permanent("routing_unavailable"));
        }
        if take(&self.timed_out) {
            return std::future::pending().await;
        }
        self.acknowledged.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn take(count: &AtomicUsize) -> bool {
    let mut value = count.load(Ordering::SeqCst);
    while value > 0 {
        match count.compare_exchange_weak(value, value - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(current) => value = current,
        }
    }
    false
}
