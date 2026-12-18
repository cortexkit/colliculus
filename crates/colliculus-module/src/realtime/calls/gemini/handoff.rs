use super::{super::*, tools, GeminiLive};
use crate::peers::PeerTransport;
use colliculus_core::realtime::{GeminiHandOffAttempt, GeminiHandOffState};
use handoffs::Outcome;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::{sync::RwLock, time::Instant};

const PASSED: &str = "Passed on. The answer will be read out on this call when it comes.";
const FAILED: &str = "Delivery failed.";

pub(super) struct HandOffs {
    yield_refused: AtomicBool,
    frozen: watch::Sender<bool>,
    ended_at: watch::Sender<Option<Instant>>,
    active: RwLock<()>,
}

impl Default for HandOffs {
    fn default() -> Self {
        Self {
            yield_refused: AtomicBool::new(false),
            frozen: watch::channel(false).0,
            ended_at: watch::channel(None).0,
            active: RwLock::new(()),
        }
    }
}

impl HandOffs {
    pub(super) fn ended(&self) {
        self.ended_at.send_replace(Some(Instant::now()));
    }

    /// Dropping the deliver futures before returning prevents a later poll or resend.
    pub(super) async fn freeze(&self) {
        self.frozen.send_replace(true);
        let _drained = self.active.write().await;
    }

    async fn frozen(&self) {
        let _ = self.frozen.subscribe().wait_for(|frozen| *frozen).await;
    }

    async fn end_grace(&self, timeout: Duration) {
        let ended = *self
            .ended_at
            .subscribe()
            .wait_for(Option::is_some)
            .await
            .expect("handoffs still owns the sender");
        tokio::time::sleep_until(ended.expect("waited for the end") + timeout).await;
    }
}

type ResultSender = watch::Sender<Option<ToolCallAnswer>>;

pub(super) async fn run(
    service: Arc<Calls>,
    live: Arc<GeminiLive>,
    record_id: String,
    deadline: Instant,
    result: ResultSender,
) {
    let active = live.handoffs.active.read().await;
    let (send_id, words) = {
        // The commit lock prevents a queued worker from claiming lines after the end.
        let attached = service.gemini_live.lock().unwrap();
        let early = if Instant::now() >= deadline {
            Some(ToolCallAnswer::new(HAND_OFF_TIMEOUT_RESULT.into(), true))
        } else if !attached.contains_key(&record_id) || *live.handoffs.frozen.borrow() {
            Some(tools::ended())
        } else {
            None
        };
        if let Some(answer) = early {
            result.send_replace(Some(answer));
            return;
        }
        match service
            .store
            .claim_gemini_handoff(&record_id, service.now())
        {
            Ok(Some(claim)) => claim,
            Ok(None) => {
                result.send_replace(Some(ToolCallAnswer::new(
                    HAND_OFF_EMPTY_RESULT.into(),
                    false,
                )));
                return;
            }
            Err(_) => {
                result.send_replace(Some(ToolCallAnswer::new(FAILED.into(), true)));
                return;
            }
        }
    };
    let delivery = Delivery {
        service,
        live: live.clone(),
        record_id,
        send_id,
        deadline,
        result,
        accepted: AtomicBool::new(false),
        saved_acceptance: AtomicBool::new(false),
    };
    let end_grace = live.handoffs.end_grace(delivery.service.timeout());
    let grace_elapsed = {
        let deliver = handoffs::deliver_gemini(&delivery, delivery.send_id.clone(), &words);
        tokio::pin!(deliver, end_grace);
        let mut deadline_elapsed = false;
        let (outcome, grace_elapsed) = loop {
            tokio::select! {
                biased;
                _ = live.handoffs.frozen() => break (Outcome::Unknown, false),
                _ = &mut end_grace => break (Outcome::Unknown, true),
                _ = tokio::time::sleep_until(deadline), if !deadline_elapsed => {
                    delivery.answer(HAND_OFF_TIMEOUT_RESULT, true);
                    deadline_elapsed = true;
                }
                outcome = &mut deliver => break (outcome, false),
            }
        };
        delivery.finish(outcome);
        grace_elapsed
    };
    drop(active);
    if grace_elapsed {
        // Bound in-flight work even when no transcript consumer is waiting for it.
        live.handoffs.freeze().await;
    }
}

pub(in crate::realtime::calls) struct Delivery {
    service: Arc<Calls>,
    live: Arc<GeminiLive>,
    record_id: String,
    send_id: String,
    deadline: Instant,
    result: ResultSender,
    accepted: AtomicBool,
    saved_acceptance: AtomicBool,
}

impl Delivery {
    pub(in crate::realtime::calls) fn call_id(&self) -> &str {
        &self.live.call_id
    }

    pub(in crate::realtime::calls) fn agent_id(&self) -> &str {
        &self.live.fork.agent
    }

    pub(in crate::realtime::calls) fn target(&self) -> Option<front::Fork> {
        let attached = self.service.gemini_live.lock().unwrap();
        attached
            .contains_key(&self.record_id)
            .then(|| self.live.fork.clone())
    }

    pub(in crate::realtime::calls) fn yield_refused(&self) -> &AtomicBool {
        &self.live.handoffs.yield_refused
    }

    pub(in crate::realtime::calls) fn notice_display(&self) -> Option<&Arc<dyn PeerTransport>> {
        self.service
            .front
            .as_ref()
            .map(|front| &front.notice_display)
    }

    pub(in crate::realtime::calls) fn register(&self, id: &str, target: &front::Fork) -> bool {
        let attached = self.service.gemini_live.lock().unwrap();
        if !attached.contains_key(&self.record_id) || *self.live.handoffs.frozen.borrow() {
            return false;
        }
        let attempt = GeminiHandOffAttempt {
            send_id: id.into(),
            agent: target.agent.clone(),
            head: target.target.clone(),
            accepted: false,
            failure: None,
        };
        if self
            .service
            .store
            .register_gemini_handoff_attempt(
                &self.record_id,
                &self.send_id,
                attempt,
                self.service.now(),
            )
            .is_err()
        {
            return false;
        }
        self.live.reports.lock().unwrap().reply_targets.insert(
            id.into(),
            (target.agent.clone(), target.target.session.clone()),
        );
        true
    }

    pub(in crate::realtime::calls) fn accepted(&self, id: &str) {
        self.accepted.store(true, Relaxed);
        if !self.saved_acceptance.load(Relaxed) && self.observe(id, None) {
            self.saved_acceptance.store(true, Relaxed);
        }
        self.answer(PASSED, false);
    }

    pub(in crate::realtime::calls) fn attempt_failed(&self, id: &str, reason: &str) -> bool {
        self.accepted.store(false, Relaxed);
        self.saved_acceptance.store(false, Relaxed);
        self.observe(id, Some(reason))
    }

    fn observe(&self, id: &str, failure: Option<&str>) -> bool {
        self.service
            .store
            .observe_gemini_handoff_attempt(
                &self.record_id,
                &self.send_id,
                id,
                failure,
                self.service.now(),
            )
            .is_ok()
    }

    fn finish(&self, outcome: Outcome) {
        use GeminiHandOffState::{Failed, Passed, Unconfirmed};
        let state = match outcome {
            Outcome::Clean | Outcome::Unobservable => Passed,
            Outcome::Unknown if self.accepted.load(Relaxed) => Passed,
            Outcome::Unknown => Unconfirmed,
            Outcome::Failed => Failed,
        };
        if (state != Passed || !self.saved_acceptance.load(Relaxed))
            && self
                .service
                .store
                .finish_gemini_handoff(&self.record_id, &self.send_id, state, self.service.now())
                .is_err()
        {
            tracing::warn!(
                send_id = self.send_id,
                code = "storage_unavailable",
                "Gemini handoff outcome not saved"
            );
        }
        match state {
            Passed => self.answer(PASSED, false),
            Failed => self.answer(FAILED, true),
            Unconfirmed => self.answer(HAND_OFF_TIMEOUT_RESULT, true),
            GeminiHandOffState::Sending => unreachable!(),
        }
    }

    fn answer(&self, text: &str, is_error: bool) {
        self.result.send_if_modified(|result| {
            if result.is_some() {
                return false;
            }
            let (text, is_error) = if Instant::now() >= self.deadline {
                (HAND_OFF_TIMEOUT_RESULT, true)
            } else {
                (text, is_error)
            };
            *result = Some(ToolCallAnswer::new(text.into(), is_error));
            true
        });
    }
}
