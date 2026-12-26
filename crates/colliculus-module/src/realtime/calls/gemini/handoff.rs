use super::{super::*, tools, GeminiLive};
use crate::peers::PeerTransport;
use colliculus_core::realtime::{GeminiHandOffAttempt, GeminiHandOffState};
use colliculus_engines::gemini_live::LiveModel;
use handoffs::Outcome;
use std::{
    future::{poll_fn, Future},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    task::Poll,
};
use tokio::{
    sync::{Notify, RwLock},
    time::Instant,
};

const PASSED: &str = "Passed on. The answer will be read out on this call when it comes.";
/// For a model that can't be told the answer when it comes.
const PASSED_ON_REQUEST: &str =
    "Passed on. The person can ask for the answer at any time, and it will also be in the chat.";
const FAILED: &str = "Delivery failed.";
/// What became of a request whose run ended before it got in, in the words the
/// call's instructions use for the agent.
const NOT_REACHED: &str = "It didn't reach your full self. The person can ask again later.";
/// The same when the agent's account is the reason.
const NO_ROOM: &str = "It didn't reach your full self, because your account has no room right now. The person can ask again later.";
/// Corrects an earlier "Passed on".
const NOT_THROUGH: &str = "It didn't reach your full self after all, so nothing was started.";

pub(super) struct HandOffs {
    yield_refused: AtomicBool,
    frozen: watch::Sender<bool>,
    ended_at: Mutex<Option<Instant>>,
    active: RwLock<()>,
    polling: Mutex<()>,
    changed: Notify,
}

impl Default for HandOffs {
    fn default() -> Self {
        Self {
            yield_refused: AtomicBool::new(false),
            frozen: watch::channel(false).0,
            ended_at: Mutex::default(),
            active: RwLock::new(()),
            polling: Mutex::default(),
            changed: Notify::new(),
        }
    }
}

impl HandOffs {
    pub(super) fn ended(&self) {
        *self.ended_at.lock().unwrap() = Some(Instant::now());
    }

    pub(super) async fn freeze(
        &self,
        service: &Calls,
        committed: &Record,
    ) -> Result<Record, Refusal> {
        let deadline = self
            .ended_at
            .lock()
            .unwrap()
            .expect("terminal commit precedes freeze")
            + service.timeout().min(end_message::REQUESTS_MAX);
        let record = loop {
            let changed = self.changed.notified();
            {
                // Take the snapshot and close the gate between polls, so a
                // runner request cannot start after the snapshot is taken.
                let _polling = self.polling.lock().unwrap();
                let record = service.current_gemini(committed);
                let ready = record.as_ref().is_ok_and(|record| {
                    super::token::binding(record).is_ok_and(|binding| {
                        binding.handoffs.iter().all(|send| {
                            send.state != GeminiHandOffState::Sending
                                || send.frozen_state() != GeminiHandOffState::Unconfirmed
                        })
                    })
                });
                if ready || Instant::now() >= deadline {
                    self.frozen.send_replace(true);
                    break record;
                }
            }
            let _ = tokio::time::timeout_at(deadline, changed).await;
        };
        // Drop the deliver futures (and their text) before building the transcript.
        let _drained = self.active.write().await;
        record
    }

    async fn frozen(&self) {
        let _ = self.frozen.subscribe().wait_for(|frozen| *frozen).await;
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
    let _active = live.handoffs.active.read().await;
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
        arrived: AtomicBool::new(false),
        saved_acceptance: AtomicBool::new(false),
        saved_arrival: AtomicBool::new(false),
    };
    let deliver = handoffs::deliver_gemini(&delivery, delivery.send_id.clone(), &words);
    tokio::pin!(deliver);
    let guarded = poll_fn(|cx| {
        let _polling = live.handoffs.polling.lock().unwrap();
        if *live.handoffs.frozen.borrow() {
            return Poll::Pending;
        }
        deliver
            .as_mut()
            .poll(cx)
            .map(|outcome| delivery.finish(outcome))
    });
    tokio::pin!(guarded);
    let mut deadline_elapsed = false;
    loop {
        tokio::select! {
            biased;
            _ = live.handoffs.frozen() => {
                delivery.answer(HAND_OFF_TIMEOUT_RESULT, true);
                return;
            }
            _ = tokio::time::sleep_until(deadline), if !deadline_elapsed => {
                delivery.answer(HAND_OFF_TIMEOUT_RESULT, true);
                deadline_elapsed = true;
            }
            failed = &mut guarded => {
                if let Some((result, correction)) = failed {
                    // Catalog I/O must not hold the lock that freezes the final
                    // hand-off states for the transcript.
                    delivery.say_failed(result, correction).await;
                }
                return;
            }
        }
    }
}

pub(in crate::realtime::calls) struct Delivery {
    service: Arc<Calls>,
    live: Arc<GeminiLive>,
    record_id: String,
    send_id: String,
    deadline: Instant,
    result: ResultSender,
    /// The agent's session has the message.
    arrived: AtomicBool,
    saved_acceptance: AtomicBool,
    saved_arrival: AtomicBool,
}

impl Delivery {
    pub(in crate::realtime::calls) fn call_id(&self) -> &str {
        &self.live.call_id
    }

    pub(in crate::realtime::calls) fn fork(&self) -> (&Calls, &call_fork::CallFork) {
        (&self.service, &self.live.fork)
    }

    pub(in crate::realtime::calls) fn target(&self) -> Option<front::Head> {
        let attached = self.service.gemini_live.lock().unwrap();
        attached
            .contains_key(&self.record_id)
            .then(|| self.live.fork.head())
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

    pub(in crate::realtime::calls) fn register(&self, id: &str, target: &front::Head) -> bool {
        let attached = self.service.gemini_live.lock().unwrap();
        if !attached.contains_key(&self.record_id) || *self.live.handoffs.frozen.borrow() {
            return false;
        }
        let attempt = GeminiHandOffAttempt {
            send_id: id.into(),
            agent: target.agent.clone(),
            head: target.target.clone(),
            accepted: false,
            on_its_way: false,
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
        let mut reports = self.live.reports.lock().unwrap();
        reports.reply_targets.insert(
            id.into(),
            (target.agent.clone(), target.target.session.clone()),
        );
        reports.requests.insert(id.into(), self.send_id.clone());
        true
    }

    /// The runner took the attempt `id`. `arrived` once the agent's session has it.
    pub(in crate::realtime::calls) fn accepted(&self, id: &str, arrived: bool) {
        self.arrived.fetch_or(arrived, Relaxed);
        if arrived && !self.saved_arrival.load(Relaxed) {
            if self.observe(id, None) {
                self.saved_acceptance.store(true, Relaxed);
                self.saved_arrival.store(true, Relaxed);
            }
        } else if !self.saved_acceptance.load(Relaxed) {
            let store = &self.service.store;
            let now = self.service.now();
            if self.saved(store.queue_gemini_handoff_attempt(
                &self.record_id,
                &self.send_id,
                id,
                now,
            )) {
                self.saved_acceptance.store(true, Relaxed);
            }
        }
        self.passed();
    }

    pub(in crate::realtime::calls) fn attempt_failed(&self, id: &str, reason: &str) -> bool {
        self.arrived.store(false, Relaxed);
        self.saved_acceptance.store(false, Relaxed);
        self.saved_arrival.store(false, Relaxed);
        self.observe(id, Some(reason))
    }

    fn observe(&self, id: &str, failure: Option<&str>) -> bool {
        self.saved(self.service.store.observe_gemini_handoff_attempt(
            &self.record_id,
            &self.send_id,
            id,
            failure,
            self.service.now(),
        ))
    }

    fn saved(&self, result: Result<(), Refusal>) -> bool {
        self.live.handoffs.changed.notify_one();
        result.is_ok()
    }

    fn finish(&self, outcome: Outcome) -> Option<(&'static str, &'static str)> {
        use GeminiHandOffState::{Failed, Passed, Unconfirmed};
        let state = match outcome {
            // Only the run after a message that arrived can be unobservable.
            Outcome::Clean | Outcome::Unobservable => Passed,
            Outcome::Unknown if self.arrived.load(Relaxed) => Passed,
            Outcome::Unknown => Unconfirmed,
            Outcome::Failed | Outcome::NotReached { .. } => Failed,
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
        self.live.handoffs.changed.notify_one();
        match state {
            Passed => self.passed(),
            Failed => {
                return Some(match outcome {
                    Outcome::NotReached { no_room: true } => (NO_ROOM, NO_ROOM),
                    Outcome::NotReached { no_room: false } => (NOT_REACHED, NOT_REACHED),
                    _ => (FAILED, NOT_THROUGH),
                });
            }
            Unconfirmed => {
                let result = self.result.borrow().clone();
                if result.is_some_and(|told| !told.is_error) {
                    // The runner had taken the request, so the voice called it passed on.
                    self.service
                        .doubt_gemini_hand_off(&self.record_id, &self.send_id);
                } else {
                    self.answer(HAND_OFF_TIMEOUT_RESULT, true);
                }
            }
            GeminiHandOffState::Sending => unreachable!(),
        }
        None
    }

    async fn say_failed(&self, result: &str, correction: &str) {
        let deferred = self
            .service
            .deferred_call_words(&self.live.agent_name)
            .await;
        if self.result.borrow().is_none() {
            self.answer(deferred.as_deref().unwrap_or(result), true);
        } else {
            self.service.correct_gemini_voice(
                &self.record_id,
                &self.send_id,
                deferred.as_deref().unwrap_or(correction),
            );
        }
    }

    fn passed(&self) {
        let text = match self.live.model {
            LiveModel::Live1 => PASSED,
            LiveModel::Duplex1 => PASSED_ON_REQUEST,
        };
        self.answer(text, false);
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
