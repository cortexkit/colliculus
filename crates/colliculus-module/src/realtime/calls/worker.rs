use super::*;
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};
use std::collections::HashSet;

impl Calls {
    pub(super) fn start_call(
        self: &Arc<Self>,
        record: Record,
        request: AccountForRequest,
        session: Box<dyn CallSession>,
        permit: Permit,
        fork: Option<front::Fork>,
    ) {
        let (end, ended) = watch::channel(false);
        let (answer, _) = watch::channel(None);
        let (events, _) = broadcast::channel(32);
        let live = Arc::new(Live {
            end,
            answer,
            events,
            target: Mutex::new(fork.clone()),
            fork: Mutex::new(fork),
            preparing: tokio::sync::Mutex::new(0),
            prepare_epoch: std::sync::atomic::AtomicU64::new(0),
            asking: Mutex::new(None),
            retiring: Mutex::new(Vec::new()),
            closing: std::sync::atomic::AtomicBool::new(false),
            refresh_on_ask: std::sync::atomic::AtomicBool::new(false),
        });
        self.live.lock().unwrap().insert(
            (
                record.usage.principal.clone(),
                record.usage.call_id.clone().unwrap(),
            ),
            live.clone(),
        );
        let service = self.clone();
        self.spawn(async move {
            service
                .run_call(record, request, session, permit, live, ended)
                .await;
        });
    }

    async fn run_call(
        self: Arc<Self>,
        mut record: Record,
        request: AccountForRequest,
        mut session: Box<dyn CallSession>,
        permit: Permit,
        live: Arc<Live>,
        mut ended: watch::Receiver<bool>,
    ) {
        self.observe(&record.admission, ObserveKind::AdmissionStarted, "started")
            .await;
        let call = record.usage.call_id.clone().unwrap();
        let mut pending = HashSet::new();
        let mut speech = false;
        let mut activity = self.now();
        let sender = live.fork.lock().unwrap().as_ref().map(|_| session.sender());
        let mut runtime =
            runtime::Runtime::new(sender, live.fork.lock().unwrap().as_ref(), self.now());
        let mut renew_at = halfway(&record.admission, self.now());
        let connected = loop {
            let now = self.now();
            if *ended.borrow()
                || now >= record.admission.pin.lease_valid_until_ms
                || (!speech && !runtime.activity() && now >= activity.saturating_add(60000))
            {
                break true;
            }
            if now >= renew_at {
                record.renewal_sequence += 1;
                let mut renewal = request
                    .clone()
                    .with_mode(AccountMode::Renew)
                    .with_expected_pin(ExpectedPin {
                        id: record.admission.pin.id.clone(),
                        generation: record.admission.pin.generation,
                    });
                renewal.admission_id =
                    format!("{}/renew/{}", request.admission_id, record.renewal_sequence);
                renewal.decision_id = None;
                let until = record.admission.pin.lease_valid_until_ms;
                let result = tokio::time::timeout(
                    Duration::from_millis(until.saturating_sub(now)),
                    self.inputs.routing.account_for(renewal),
                )
                .await;
                match result {
                    Ok(Ok(mut admission))
                        if self.now() < until && admission.account == record.admission.account =>
                    {
                        admission.admission.id = request.admission_id.clone();
                        if self
                            .store
                            .update_admission(
                                &record.usage.record_id,
                                admission.clone(),
                                record.renewal_sequence,
                            )
                            .is_err()
                        {
                            break true;
                        }
                        record.admission = admission;
                        renew_at = halfway(&record.admission, self.now());
                    }
                    _ => {
                        renew_at = self
                            .now()
                            .saturating_add(self.inputs.config.renewal_retry_ms.max(1))
                    }
                }
                continue;
            }
            runtime.advance(&self, &live, &record);
            tokio::select! {
                biased;
                _ = ended.changed() => {},
                result = runtime::wait(&mut runtime.write) => {
                    match result {
                        Ok((id, write)) => {
                            let active = runtime.activity();
                            runtime.written(id, write);
                            if active && !runtime.activity() { activity = self.now(); }
                        },
                        Err(()) => break true,
                    }
                },
                result = runtime::wait(&mut runtime.ask) => runtime.answered(result),
                result = runtime::wait(&mut runtime.pack) => runtime.rebuilt(result),
                result = runtime.handoffs.next() => if let Some((call, outcome)) = result { runtime.followed(&self, &live, call, outcome); },
                _ = runtime::wait(&mut runtime.following) => { runtime.following = None; },
                _ = tokio::time::sleep(Duration::from_millis(renew_at.min(record.admission.pin.lease_valid_until_ms).saturating_sub(now).clamp(1, 100))) => {},
                update = session.next_update() => match update {
                    Some(CallUpdate::Finished(_)) | None => break false,
                    Some(update) => {
                        match &update {
                            CallUpdate::SpeechStarted => { speech = true; activity = self.now(); },
                            CallUpdate::SpeechStopped => { speech = false; activity = self.now(); },
                            CallUpdate::TranscriptionActivity => activity = self.now(),
                            CallUpdate::FrontSpeechStarted { .. } | CallUpdate::FrontSpeechStopped { .. } => activity = self.now(),
                            _ => {},
                        }
                        if !runtime.update(&update, &live, &call, self.now()) { break true; }
                        if self.update(&record, update, &mut pending).is_err() { break true; }
                    }
                }
            }
        };
        // No receive during the final read may dispatch tools or start a client write.
        runtime.close(&live);
        if connected {
            // Only items already open at the start of ending may prolong the final read.
            let mut owed = pending;
            let read = async {
                while !owed.is_empty() {
                    match session.next_update().await {
                        Some(CallUpdate::Finished(_)) | None => break,
                        Some(CallUpdate::ItemOpened(_)) => {}
                        Some(update) => {
                            runtime.transcript.observe(&update);
                            if self.update(&record, update, &mut owed).is_err() {
                                break;
                            }
                        }
                    }
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(5), read).await;
        }
        drop(session);
        let written = self
            .store
            .end_call(&record.usage.principal, &call, self.now());
        live.answer.send_replace(Some(written.clone()));
        if written.is_ok() {
            let _ = live
                .events
                .send(WatchEvent::new(WatchType::Ended, call.clone(), self.now()));
        }
        let service = self.clone();
        let cleanup = record.clone();
        let (hangup_done, done) = oneshot::channel();
        self.spawn(async move {
            service.hangup(&cleanup).await;
            let _ = hangup_done.send(());
        });
        drop(permit);
        let fork = live.fork.lock().unwrap().take();
        let service = self.clone();
        self.spawn(async move {
            service.end_fork(fork).await;
        });
        self.release(&record.admission).await;
        if let Some(message) = runtime.transcript.message(&runtime.handoffs.passed()) {
            let live = live.clone();
            let call = call.clone();
            let principal = record.usage.principal.clone();
            self.spawn(async move {
                handoffs::end(live, call, principal, message).await;
            });
        }
        if written.is_err() {
            loop {
                tokio::time::sleep(Duration::from_millis(
                    self.inputs.config.renewal_retry_ms.max(1),
                ))
                .await;
                if let Ok(answer) = self
                    .store
                    .end_call(&record.usage.principal, &call, self.now())
                {
                    live.answer.send_replace(Some(Ok(answer)));
                    let _ = live.events.send(WatchEvent::new(
                        WatchType::Ended,
                        call.clone(),
                        self.now(),
                    ));
                    break;
                }
            }
        }
        let _ = done.await;
        let _ = self.store.clear_cleanup(&record.usage.record_id);
        self.live
            .lock()
            .unwrap()
            .remove(&(record.usage.principal, call));
    }

    fn update(
        &self,
        record: &Record,
        update: CallUpdate,
        pending: &mut HashSet<String>,
    ) -> Result<(), Refusal> {
        match update {
            CallUpdate::ItemOpened(item) => {
                pending.insert(item);
            }
            CallUpdate::ItemClosed(item) => {
                pending.remove(&item);
            }
            CallUpdate::Usage(measurements) => {
                self.store
                    .record_usage(&record.usage.record_id, &measurements)?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn halfway(admission: &AccountForAnswer, now: u64) -> u64 {
    now.saturating_add(admission.pin.lease_valid_until_ms.saturating_sub(now) / 2)
        .max(now.saturating_add(1))
}
