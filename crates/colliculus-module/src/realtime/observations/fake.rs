use cortexkit_role_media::errors::Refusal;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

/// A refusal as the routing client hands it on, with routing's own code.
pub(crate) fn refused_by_routing(code: &str, detail: serde_json::Value) -> Refusal {
    let mut refusal = crate::realtime::permanent("routing_refused");
    refusal.detail.class = cortexkit_role_media::errors::routing_refusal_class(code);
    let members = &mut refusal.detail.members;
    members.extend(serde_json::from_value::<std::collections::BTreeMap<_, _>>(detail).unwrap());
    members.insert("routing_code".into(), code.into());
    refusal
}

#[derive(Default)]
pub(crate) struct Script {
    /// Refusals to answer first, in this order.
    pub answers: Mutex<std::collections::VecDeque<Refusal>>,
    pub refused: AtomicUsize,
    pub timed_out: AtomicUsize,
    pub acknowledged: AtomicUsize,
}

impl Script {
    pub async fn observe(&self) -> Result<(), Refusal> {
        let scripted = self.answers.lock().unwrap().pop_front();
        if let Some(refusal) = scripted {
            return Err(refusal);
        }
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
