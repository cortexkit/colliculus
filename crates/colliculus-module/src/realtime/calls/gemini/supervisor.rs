use super::{super::*, renewal::RenewalGate, reports::RelayReports, tools::ToolCalls};
use crate::realtime::observations::{Observations, StartReport};
use colliculus_core::{
    budget::{self, LiveHold},
    realtime::GeminiEnd,
};
use colliculus_engines::gemini_live::LiveModel;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// How often a running call looks for a withdrawn catalog.
const TRUST_CHECK: Duration = Duration::from_secs(1);

/// How long a call of either model waits before it tries a failed read or
/// write of the store again. The store is our own, so this has nothing to do
/// with how often routing may be asked to renew a permission.
pub(in crate::realtime::calls) const STORE_RETRY: Duration = Duration::from_secs(1);

/// How long nothing may happen on a call before this computer ends it. The phone
/// ends a silent call after a minute; this is for a phone that doesn't. Even while
/// people talk, minutes can pass before the phone reports a finished line, so this
/// waits much longer.
const SILENCE_MS: u64 = 300_000;

pub(in crate::realtime::calls) struct GeminiLive {
    pub(super) model: LiveModel,
    /// The trust period the call's vendor address was read in.
    pub(super) trust_id: Option<String>,
    permit: Mutex<Option<Permit>>,
    pub(super) call_id: String,
    pub(super) agent_name: String,
    pub(in crate::realtime::calls) events: broadcast::Sender<WatchEvent>,
    pub(in crate::realtime::calls) fork: Arc<call_fork::CallFork>,
    pub(super) tools: Mutex<ToolCalls>,
    pub(super) handoffs: super::handoff::HandOffs,
    pub(in crate::realtime::calls) reports: Mutex<RelayReports>,
    stopped: watch::Sender<bool>,
    pub(super) started: StartReport,
    pub(super) renewed: Notify,
    pub(super) renewing: RenewalGate,
    pub(super) extending: tokio::sync::Mutex<()>,
    active_at_ms: AtomicU64,
}

impl GeminiLive {
    pub(super) fn new(
        model: LiveModel,
        trust_id: Option<String>,
        permit: Option<Permit>,
        (call_id, agent_name): (String, String),
        fork: Arc<call_fork::CallFork>,
        renewing: RenewalGate,
        now_ms: u64,
    ) -> Self {
        Self {
            model,
            trust_id,
            permit: Mutex::new(permit),
            call_id,
            agent_name,
            events: broadcast::channel(16).0,
            fork,
            tools: Mutex::default(),
            handoffs: super::handoff::HandOffs::default(),
            reports: Mutex::default(),
            stopped: watch::channel(false).0,
            started: StartReport::default(),
            renewed: Notify::new(),
            renewing,
            extending: tokio::sync::Mutex::new(()),
            active_at_ms: AtomicU64::new(now_ms),
        }
    }

    /// Something was said, or the voice or the agent did something.
    pub(super) fn active(&self, now_ms: u64) {
        self.active_at_ms.store(now_ms, Relaxed);
    }

    pub(super) fn finish(&self, answer: &CallEndedAnswer, at_ms: u64) {
        self.handoffs.ended();
        drop(self.permit.lock().unwrap().take());
        self.stopped.send_replace(true);
        self.reports.lock().unwrap().clear();
        self.tools.lock().unwrap().clear();
        let _ = self.events.send(ended_event(answer, at_ms));
    }

    pub(super) async fn stopped(&self) {
        let _ = self.stopped.subscribe().wait_for(|stopped| *stopped).await;
    }
}

impl Calls {
    pub(super) async fn start_gemini_call(
        self: &Arc<Self>,
        record: Record,
        live: Arc<GeminiLive>,
        hold: Option<LiveHold>,
    ) {
        let observations = Observations::new(&self.inputs);
        tokio::join!(
            self.watch_gemini_lapse(&record, &live),
            self.watch_gemini_trust(&record, &live),
            self.watch_gemini_silence(&record, &live),
            observations.start(&record, live.started.clone()),
            self.extend_gemini_hold(&record, &live, hold)
        );
    }

    async fn watch_gemini_lapse(self: &Arc<Self>, record: &Record, live: &GeminiLive) {
        loop {
            let delay = match self.current_gemini(record) {
                Ok(current) if current.terminal => return,
                Ok(current) => {
                    let remaining = current
                        .admission
                        .pin
                        .lease_valid_until_ms
                        .saturating_sub(self.now());
                    if remaining == 0 {
                        // If the phone never asked for a renewal, it has gone. That is
                        // no failure of the call.
                        let failure = live
                            .renewing
                            .failed()
                            .map(|failed| crate::realtime::lapse_failure(failed.code.as_deref()));
                        match self.commit_gemini_end(&current, GeminiEnd::Lapse(failure)) {
                            Ok(Some(_)) => return,
                            Ok(None) => continue, // A renewal won the race with the timer.
                            Err(_) => STORE_RETRY,
                        }
                    } else {
                        Duration::from_millis(remaining)
                    }
                }
                Err(_) => STORE_RETRY,
            };
            tokio::select! {
                _ = live.stopped() => return,
                _ = live.renewed.notified() => {},
                _ = tokio::time::sleep(delay) => {},
            }
        }
    }

    async fn watch_gemini_trust(self: &Arc<Self>, record: &Record, live: &GeminiLive) {
        loop {
            let mut delay = TRUST_CHECK;
            if self.inputs.catalog.withdrawn() {
                let failure = crate::realtime::withdrawn_failure();
                if self
                    .commit_gemini_end(record, GeminiEnd::CatalogWithdrawn(failure))
                    .is_ok()
                {
                    return;
                }
                delay = STORE_RETRY;
            }
            tokio::select! {
                biased;
                _ = live.stopped() => return,
                _ = tokio::time::sleep(delay) => {},
            }
        }
    }

    async fn watch_gemini_silence(self: &Arc<Self>, record: &Record, live: &GeminiLive) {
        loop {
            let until = live.active_at_ms.load(Relaxed).saturating_add(SILENCE_MS);
            let mut delay = Duration::from_millis(until.saturating_sub(self.now()));
            if delay.is_zero() {
                if self.commit_gemini_end(record, GeminiEnd::Silence).is_ok() {
                    tracing::info!(
                        call_id = live.call_id,
                        code = "silence",
                        "Gemini call ended"
                    );
                    return;
                }
                delay = STORE_RETRY;
            }
            tokio::select! {
                biased;
                _ = live.stopped() => return,
                _ = tokio::time::sleep(delay) => {},
            }
        }
    }

    async fn extend_gemini_hold(
        self: &Arc<Self>,
        record: &Record,
        live: &GeminiLive,
        hold: Option<LiveHold>,
    ) {
        let Some(mut hold) = hold else { return };
        loop {
            tokio::select! {
                biased;
                _ = live.stopped() => return,
                _ = tokio::time::sleep(Duration::from_millis(hold.next_at_ms().saturating_sub(self.now()))) => {},
            }
            let guard = live.extending.lock().await;
            if *live.stopped.borrow() {
                return;
            }
            let now = self.now();
            if !hold.due(now) {
                continue;
            }
            match self.current_gemini(record) {
                Ok(current) if current.terminal => return,
                Ok(current) if now < current.admission.pin.lease_valid_until_ms => {}
                _ => {
                    // A renewal can win the race with lease expiry. Keep the
                    // hold until the lapse watcher actually ends the call.
                    drop(guard);
                    tokio::select! {
                        _ = live.stopped() => return,
                        _ = tokio::time::sleep(STORE_RETRY) => {},
                    }
                    continue;
                }
            }
            let end = match hold.extend(now).await {
                Ok(budget_id) => {
                    let budget_id = budget_id.map(str::to_owned);
                    let hold_id = hold.take_hold();
                    if budget_id.is_some() || hold_id.is_some() {
                        if let Err(error) = self.store.record_gemini_budget(
                            &record.usage.record_id,
                            budget_id.as_deref(),
                            hold_id.as_ref(),
                            self.now(),
                        ) {
                            if let Some(hold_id) = hold_id {
                                let _ = self
                                    .budget
                                    .release(&hold_id, budget::ReleaseUse::MayHaveBeenSent)
                                    .await;
                            }
                            if error.code == "call_id_reuse" {
                                return;
                            }
                            Some(GeminiEnd::Storage(super::super::storage_failure(error)))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
                Err(limit) => Some(GeminiEnd::SpendLimit(budget::failure(&limit, self.now()))),
            };
            if let Some(end) = end {
                drop(guard);
                while self.commit_gemini_end(record, end.clone()).is_err() {
                    tokio::select! {
                        _ = live.stopped() => return,
                        _ = tokio::time::sleep(STORE_RETRY) => {},
                    }
                }
                return;
            }
        }
    }
}
