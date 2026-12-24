use super::*;
use crate::realtime::notice;
use colliculus_core::budget::{self, LiveHold};
use colliculus_engines::engine::realtime::ClientEvent;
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
        budget_hold: Option<LiveHold>,
    ) {
        let (end, ended) = watch::channel(false);
        let (answer, _) = watch::channel(None);
        let (events, _) = broadcast::channel(32);
        let live = Arc::new(Live {
            replies: Mutex::default(),
            record_id: record.usage.record_id.clone(),
            log: crate::logging::RequestLog::new(
                "realtime.front_prepare",
                &record.usage.principal,
                &serde_json::json!({
                    "call_id": record.usage.call_id, "decision_id": record.usage.decision_id,
                    "provider": record.usage.provider, "model": record.usage.model,
                }),
            ),
            cleanup_ready: std::sync::atomic::AtomicBool::new(false),
            end,
            answer,
            events,
            target: Mutex::new(fork.clone()),
            yield_refused: std::sync::atomic::AtomicBool::new(false),
            notice_display: self
                .front
                .as_ref()
                .map(|front| front.notice_display.clone()),
            fork: Mutex::new(fork),
            preparing: tokio::sync::Mutex::new(0),
            prepare_epoch: std::sync::atomic::AtomicU64::new(0),
            asking: Mutex::new(None),
            retiring: Mutex::new(Vec::new()),
            closing: std::sync::atomic::AtomicBool::new(false),
            refresh_on_ask: std::sync::atomic::AtomicBool::new(false),
            turn_dirty: std::sync::atomic::AtomicBool::new(false),
            board_wake: std::sync::atomic::AtomicU64::new(0),
            context_wake: Notify::new(),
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
                .run_call(record, request, session, permit, live, ended, budget_hold)
                .await;
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_call(
        self: Arc<Self>,
        mut record: Record,
        request: AccountForRequest,
        mut session: Box<dyn CallSession>,
        permit: Permit,
        live: Arc<Live>,
        mut ended: watch::Receiver<bool>,
        mut budget_hold: Option<LiveHold>,
    ) {
        let call = record.usage.call_id.clone().unwrap();
        let start = AccountObserveRequest::new(
            format!("{}/started", record.admission.admission.id),
            ObserveKind::AdmissionStarted,
        )
        .with_admission_id(&record.admission.admission.id)
        .with_run_id(&call)
        .with_observed_at_ms(self.now());
        let _ =
            tokio::time::timeout(self.timeout(), self.inputs.routing.account_observe(start)).await;
        let mut served = true;
        let mut vendor_failure = None;
        let mut pending = HashSet::new();
        let mut speech = false;
        let mut activity = self.now();
        let sender = live.fork.lock().unwrap().as_ref().map(|_| session.sender());
        let voice = sender.is_some();
        let mut runtime =
            runtime::Runtime::new(sender, live.fork.lock().unwrap().as_ref(), self.now());
        let mut renew_at = halfway(&record.admission, self.now());
        // Set when this module ends the call itself, by the spending limit or
        // by a withdrawn catalog.
        let mut stop_failure = None;
        let mut limit_reached = false;
        let connected = loop {
            let now = self.now();
            if *ended.borrow()
                || now >= record.admission.pin.lease_valid_until_ms
                || (!speech && !runtime.activity() && now >= activity.saturating_add(60000))
            {
                break true;
            }
            if self.inputs.catalog.withdrawn() {
                stop_failure = Some(crate::realtime::withdrawn_failure());
                break true;
            }
            if let Some(hold) = budget_hold.as_mut().filter(|hold| hold.due(now)) {
                match hold.extend(now).await {
                    Ok(Some(id)) => {
                        if self
                            .store
                            .record_budget_request_id(&record.usage.record_id, id)
                            .is_err()
                        {
                            break true;
                        }
                    }
                    Ok(None) => {}
                    Err(limit) => {
                        stop_failure = Some(budget::failure(&limit, self.now()));
                        limit_reached = true;
                        break true;
                    }
                }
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
                _ = live.context_wake.notified() => {},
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
                result = runtime::wait(&mut runtime.refresh) => runtime.refreshed(result),
                result = runtime.handoffs.next() => if let Some((call, outcome)) = result { runtime.followed(&self, &live, call, outcome); },
                _ = runtime::wait(&mut runtime.following) => { runtime.following = None; },
                _ = tokio::time::sleep(Duration::from_millis(renew_at.min(record.admission.pin.lease_valid_until_ms).saturating_sub(now).clamp(1, 100))) => {},
                update = session.next_update() => match update {
                    Some(CallUpdate::Finished(result)) => {
                        served = result.is_none();
                        vendor_failure = result;
                        break false;
                    },
                    None => break false,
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
                },
                // Consume queued vendor updates before deciding the voice is idle.
                () = std::future::ready(()), if runtime.reply_ready(&live) => {
                    runtime.start_reply(&self, &live, &record);
                },
            }
        };
        // No receive during the final read may dispatch tools or start a client write.
        runtime.close(&live);
        if voice && limit_reached {
            self.say_limit(
                &record,
                session.as_mut(),
                &mut runtime.transcript,
                &mut pending,
            )
            .await;
        }
        if connected {
            // Only input items and responses already open at closing may prolong the final read.
            let mut owed = pending;
            let mut response_owed = runtime.response_active();
            let read = async {
                while !owed.is_empty() || response_owed {
                    match session.next_update().await {
                        Some(CallUpdate::Finished(result)) => {
                            served = result.is_none();
                            vendor_failure = result;
                            break;
                        }
                        None => break,
                        Some(CallUpdate::ItemOpened(_)) => {}
                        Some(update) => {
                            if matches!(update, CallUpdate::ResponseDone { .. }) {
                                response_owed = false;
                            }
                            runtime.transcript.observe(&update);
                            if self.update(&record, update, &mut owed).is_err() {
                                break;
                            }
                        }
                    }
                }
            };
            let _ = tokio::time::timeout(Duration::from_secs(5), read).await;
            if response_owed {
                tracing::warn!(missed_reports = 1, "voice response usage missed at closing");
            }
        }
        drop(session);
        record.admission_served = served;
        record.usage.finished_at_ms = self.now();
        if let Some(error) = &vendor_failure {
            record.admission_failure = outcome::account_failure(
                error,
                &record.admission.admission.id,
                record.usage.finished_at_ms,
            );
            let mut log = crate::logging::RequestLog::new(
                "realtime.call",
                &record.usage.principal,
                &serde_json::json!({
                    "call_id": call, "decision_id": record.usage.decision_id,
                    "provider": record.usage.provider, "model": record.usage.model,
                    "kind": "realtime",
                }),
            );
            log.engine_kind.clone_from(&log.requested_kind);
            log.credential_id
                .clone_from(&record.admission.account.credential_id);
            log.refusal(&refusal(outcome::failure(error)));
        }
        let written = self.store.end_call_with_failure(
            &record.usage.principal,
            &call,
            record.usage.finished_at_ms,
            served,
            record.admission_failure.clone(),
            stop_failure.clone(),
        );
        tracing::info!(
            call_id = call,
            agent_id = live
                .target
                .lock()
                .unwrap()
                .as_ref()
                .map(|fork| fork.agent.as_str())
                .unwrap_or_default(),
            outcome = if written.is_ok() {
                "recorded"
            } else {
                "storage_failed"
            },
            "voice usage recorded"
        );
        live.answer.send_replace(Some(written.clone()));
        if let Ok(answer) = &written {
            let _ = live
                .events
                .send(ended_event(answer, record.usage.finished_at_ms));
        }
        let service = self.clone();
        let cleanup = record.clone();
        let (hangup_done, done) = oneshot::channel();
        self.spawn(async move {
            service.hangup(&cleanup).await;
            let _ = hangup_done.send(());
        });
        if let Some(hold) = budget_hold {
            self.spawn(async move { hold.release().await });
        }
        drop(permit);
        let fork = live.fork.lock().unwrap().take();
        let service = self.clone();
        let fork_live = live.clone();
        let cleanup = record.clone();
        let (released, release_done) = oneshot::channel();
        self.spawn(async move {
            let acknowledged = service.release_record(&cleanup).await;
            let _ = released.send(acknowledged);
            // Admission release is durable before cleanup can strand a fork across restart.
            if acknowledged {
                if let Some(fork) = fork {
                    service.end_live_fork(&fork_live, fork).await;
                }
            }
        });
        {
            let record_agent = live
                .target
                .lock()
                .unwrap()
                .as_ref()
                .map(|fork| fork.agent.clone());
            let message = runtime.transcript.message(&runtime.handoffs.passed());
            // This protocol reports nothing about a camera.
            let card = notice::from_call(
                &record.usage,
                None,
                &notice::Conversation {
                    lines: runtime.transcript.lines(),
                    omitted: 0,
                    passed_on: runtime.handoffs.passed_on(),
                },
            );
            let live = live.clone();
            let call = call.clone();
            let principal = record.usage.principal.clone();
            let service = self.clone();
            self.spawn(async move {
                if let Some(message) = message {
                    handoffs::end(live, call.clone(), principal, message, card).await;
                }
                if let Some(agent) = record_agent {
                    service.end_lease(&agent, &call).await;
                }
            });
        }
        if written.is_err() {
            loop {
                tokio::time::sleep(Duration::from_millis(
                    self.inputs.config.renewal_retry_ms.max(1),
                ))
                .await;
                let finished_at_ms = self.now();
                if let Ok(answer) = self.store.end_call_with_failure(
                    &record.usage.principal,
                    &call,
                    finished_at_ms,
                    served,
                    record.admission_failure.clone(),
                    stop_failure.clone(),
                ) {
                    tracing::info!(
                        call_id = call,
                        agent_id = live
                            .target
                            .lock()
                            .unwrap()
                            .as_ref()
                            .map(|fork| fork.agent.as_str())
                            .unwrap_or_default(),
                        outcome = "recorded",
                        "voice usage recorded"
                    );
                    let event = ended_event(&answer, finished_at_ms);
                    live.answer.send_replace(Some(Ok(answer)));
                    let _ = live.events.send(event);
                    break;
                }
            }
        }
        let _ = done.await;
        let acknowledged = release_done.await.unwrap_or(false);
        // A prepare already sent before closing may still return a fork to record and end.
        let _preparing = live.preparing.lock().await;
        if acknowledged {
            live.cleanup_ready
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = self.store.clear_cleanup(&record.usage.record_id);
        }
        self.live
            .lock()
            .unwrap()
            .remove(&(record.usage.principal, call));
    }

    async fn say_limit(
        &self,
        record: &Record,
        session: &mut dyn CallSession,
        transcript: &mut transcript::Transcript,
        pending: &mut HashSet<String>,
    ) {
        // Wait for playback as well as the response usage before the normal
        // hangup. Neither a stalled write nor silent vendor can hold it open.
        let notice = async {
            let event_id = session
                .sender()
                .send(ClientEvent::FinalSpeech {
                    text: budget::LIMIT_SENTENCE.into(),
                })
                .await
                .ok()?;
            let mut response = None;
            let mut spoken = false;
            let mut accounted = false;
            while let Some(update) = session.next_update().await {
                match &update {
                    CallUpdate::FinalSpeechCreated { response_id } => {
                        response = Some(response_id.clone())
                    }
                    CallUpdate::FrontSpeechStopped { response_id }
                        if response.as_ref() == Some(response_id) =>
                    {
                        spoken = true
                    }
                    CallUpdate::ResponseDone { response_id, .. }
                        if response.as_ref() == Some(response_id) =>
                    {
                        accounted = true
                    }
                    CallUpdate::VendorError(error)
                        if error.event_id.as_ref() == Some(&event_id) =>
                    {
                        break
                    }
                    CallUpdate::Finished(_) => break,
                    _ => {}
                }
                transcript.observe(&update);
                self.update(record, update, pending).ok()?;
                if spoken && accounted {
                    break;
                }
            }
            Some(())
        };
        let _ = tokio::time::timeout(self.timeout().min(Duration::from_secs(5)), notice).await;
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
            CallUpdate::ResponseDone {
                usage: Some(report),
                ..
            } => {
                let mapped = usage::response(&report);
                let recorded = self.store.record_response_usage(
                    &record.usage.record_id,
                    colliculus_core::realtime::ResponseReport {
                        measurements: &mapped.measurements,
                        input_tokens: report.input_tokens.as_deref(),
                        output_tokens: report.output_tokens.as_deref(),
                        input_details: mapped.input_details,
                        output_details: report.output_token_details.is_some(),
                    },
                )?;
                let missing = [
                    &recorded.response_totals.input,
                    &recorded.response_totals.output,
                ]
                .into_iter()
                .filter(|side| side.degraded && side.missing_total)
                .count();
                if missing > 0 {
                    tracing::warn!(
                        missing_usage_sides = missing,
                        "incomplete degraded response total omitted"
                    );
                }
            }
            CallUpdate::TranscriptionUsage(measurements) => {
                let seconds: Vec<_> = measurements
                    .into_iter()
                    .filter(|measurement| {
                        use cortexkit_role_media::usage::{Measure, MeasurementRole, Source, Unit};
                        let billed = measurement.role == MeasurementRole::InputAudio
                            && measurement.unit == Unit::Second
                            && measurement.measure == Measure::Billed
                            && measurement.source == Source::VendorReply;
                        if !billed {
                            tracing::warn!(
                                report_type = "transcription",
                                dropped_measurements = 1,
                                "unpriced transcription report dropped"
                            );
                        }
                        billed
                    })
                    .collect();
                if !seconds.is_empty() {
                    self.store
                        .record_transcription_usage(&record.usage.record_id, &seconds)?;
                }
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
