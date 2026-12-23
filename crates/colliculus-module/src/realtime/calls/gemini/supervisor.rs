use super::{
    super::{claims::Claim, *},
    reports::RelayReports,
    tools::ToolCalls,
};
use crate::realtime::observations::Observations;
use colliculus_core::{
    budget::{self, LiveHold, MINUTE_MS},
    realtime::GeminiEnd,
};
use colliculus_engines::gemini_live::LiveModel;

/// How often a running call looks for a withdrawn catalog.
const TRUST_CHECK: Duration = Duration::from_secs(1);

pub(in crate::realtime::calls) struct GeminiLive {
    pub(super) model: LiveModel,
    /// The trust period the call's vendor address was read in.
    pub(super) trust_id: Option<String>,
    permit: Mutex<Option<Permit>>,
    pub(super) call_id: String,
    pub(in crate::realtime::calls) events: broadcast::Sender<WatchEvent>,
    pub(super) fork: front::Fork,
    pub(super) tools: Mutex<ToolCalls>,
    pub(super) handoffs: super::handoff::HandOffs,
    pub(in crate::realtime::calls) reports: Mutex<RelayReports>,
    stopped: watch::Sender<bool>,
    pub(super) renewed: Notify,
    pub(super) renewing: tokio::sync::Mutex<()>,
    pub(super) extending: tokio::sync::Mutex<()>,
}

impl GeminiLive {
    pub(super) fn new(
        model: LiveModel,
        trust_id: Option<String>,
        permit: Option<Permit>,
        call_id: String,
        fork: front::Fork,
    ) -> Self {
        Self {
            model,
            trust_id,
            permit: Mutex::new(permit),
            call_id,
            events: broadcast::channel(16).0,
            fork,
            tools: Mutex::default(),
            handoffs: super::handoff::HandOffs::default(),
            reports: Mutex::default(),
            stopped: watch::channel(false).0,
            renewed: Notify::new(),
            renewing: tokio::sync::Mutex::new(()),
            extending: tokio::sync::Mutex::new(()),
        }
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
        claim: Claim,
    ) {
        let start = async {
            let stopped = live.stopped.subscribe();
            if !*stopped.borrow() {
                Observations::new(&self.inputs)
                    .start(&record, stopped)
                    .await;
            }
            // The claim keeps repeats behind the attach renewal, but does not
            // keep a terminal commit behind an unresponsive routing peer.
            let _ = self.renew_gemini_admission(&record).await;
            drop(claim);
        };
        tokio::join!(
            self.watch_gemini_lapse(&record, &live),
            self.watch_gemini_trust(&record, &live),
            start,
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
                        match self.commit_gemini_end(&current, GeminiEnd::Lapse) {
                            Ok(Some(_)) => return,
                            Ok(None) => continue, // A renewal won the race with the timer.
                            Err(_) => self.gemini_end_retry_ms(),
                        }
                    } else {
                        remaining
                    }
                }
                Err(_) => self.gemini_end_retry_ms(),
            };
            tokio::select! {
                _ = live.stopped() => return,
                _ = live.renewed.notified() => {},
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {},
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
                delay = Duration::from_millis(self.gemini_end_retry_ms());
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
        let mut next = record.usage.started_at_ms.saturating_add(MINUTE_MS);
        loop {
            tokio::select! {
                biased;
                _ = live.stopped() => return,
                _ = tokio::time::sleep(Duration::from_millis(next.saturating_sub(self.now()))) => {},
            }
            let guard = live.extending.lock().await;
            if *live.stopped.borrow() {
                return;
            }
            let now = self.now();
            if !hold.due(now) {
                // Attach restarts the minute after setup started; wait for it
                // instead of polling.
                next = hold.next_at_ms();
                continue;
            }
            next = now.saturating_add(MINUTE_MS);
            let Ok(current) = self.current_gemini(record) else {
                continue;
            };
            if current.terminal || now >= current.admission.pin.lease_valid_until_ms {
                continue;
            }
            match hold.extend(now).await {
                Ok(budget_id) => {
                    let budget_id = budget_id.map(str::to_owned);
                    let hold_id = hold.take_hold_id();
                    if budget_id.is_some() || hold_id.is_some() {
                        if let Err(error) = self.store.record_gemini_budget(
                            &record.usage.record_id,
                            budget_id.as_deref(),
                            hold_id.as_deref(),
                            self.now(),
                        ) {
                            if let Some(hold_id) = hold_id {
                                let _ = self.budget.release(&hold_id).await;
                                return;
                            }
                            if error.code == "call_id_reuse" {
                                return;
                            }
                        }
                    }
                }
                Err(limit) => {
                    drop(guard);
                    let failure = budget::failure(&limit, self.now());
                    while self
                        .commit_gemini_end(record, GeminiEnd::SpendLimit(failure.clone()))
                        .is_err()
                    {
                        tokio::select! {
                            _ = live.stopped() => return,
                            _ = tokio::time::sleep(Duration::from_millis(self.gemini_end_retry_ms())) => {},
                        }
                    }
                    return;
                }
            }
        }
    }

    fn gemini_end_retry_ms(&self) -> u64 {
        self.inputs.config.renewal_retry_ms.max(1)
    }
}
