use super::*;
use crate::{attempt::outcome, realtime::audio::too_large};
use colliculus_core::{
    budget::{self, Attribution, LiveHold},
    jobs::PendingKey,
};
use colliculus_engines::engine::EngineFailure;
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};
use cortexkit_role_routing::observe::AccountObserveRequest;
use futures_util::FutureExt;
use std::ops::ControlFlow;

/// The most provider updates taken between two audio frames, so that a provider
/// with a lot to say doesn't hold up the audio in turn.
const UPDATES_BETWEEN_FRAMES: usize = 64;

pub(super) struct Run {
    pub accepted: Option<oneshot::Sender<Result<(), Refusal>>>,
    pub segments: Vec<cortexkit_role_media::streams::Segment>,
    pub next_segment: u64,
    pub key: (String, String),
    pub request: StreamRequest,
    pub binding: EngineBinding,
    pub base: String,
    /// The trust period `base` was read in.
    pub trust_id: Option<String>,
    pub adapter: Arc<dyn StreamEngine>,
    pub live: Arc<Live>,
    pub cancelled: watch::Receiver<bool>,
    pub events: events::EventSender,
    pub _permit: Option<Permit>,
    pub routing_failure: Option<AccountObserveRequest>,
    pub budget_cost: Option<u64>,
    pub budget_hold: Option<LiveHold>,
}

impl Run {
    fn vendor_failure(
        &mut self,
        admission: &AccountForAnswer,
        error: &EngineFailure,
        now_ms: u64,
    ) -> Failure {
        self.routing_failure = outcome::account_failure(error, &admission.admission.id, now_ms);
        let failure = outcome::failure(error);
        let mut log = crate::logging::RequestLog::new(
            "media.stream_transcribe",
            &self.key.0,
            &serde_json::json!({
                "stream_id": self.key.1, "agent_id": self.request.agent_id,
                "decision_id": self.request.decision_id, "provider": self.binding.engine.provider,
                "model": self.binding.engine.model, "kind": self.binding.engine.kind,
            }),
        );
        log.credential_id
            .clone_from(&admission.account.credential_id);
        log.engine_kind.clone_from(&log.requested_kind);
        let mut logged = refusal(failure.clone());
        outcome::add_fault(&mut logged, error);
        log.refusal(&logged);
        failure
    }

    fn emit(&mut self, event: StreamEvent) -> Result<(), Failure> {
        let events =
            colliculus_engines::engine::stream::normalize_event(event, &mut self.next_segment)
                .map_err(|error| outcome::failure(&error))?;
        for event in events {
            if let StreamEvent::Final {
                segment,
                text,
                words,
            } = &event
            {
                if !text.trim().is_empty() {
                    self.segments
                        .push(cortexkit_role_media::streams::Segment::new(
                            *segment,
                            text.clone(),
                            words.clone(),
                        ));
                }
            }
            self.events.send(event);
        }
        Ok(())
    }
}

impl Streams {
    async fn permit_send(&self, trust_id: Option<&str>) -> Result<(), Refusal> {
        self.inputs
            .catalog
            .permit_send(trust_id)
            .await
            .map_err(|error| engine_unavailable(error.reason()))
    }

    pub(super) async fn run(&self, mut run: Run) -> Result<StreamAnswer, Refusal> {
        let conversation = format!(
            "stream:{:x}",
            Sha256::digest(
                serde_json::to_vec(
                    &serde_json::json!({"principal":run.key.0,"stream_id":run.key.1})
                )
                .map_err(|_| invalid("stream_id"))?
            )
        );
        let admission_id = format!("{conversation}/s/{}", uuid::Uuid::new_v4().simple());
        let request = AccountForRequest::new(
            &run.binding.account_provider,
            &run.binding.engine.model,
            conversation,
            &admission_id,
        )
        .with_decision_id(run.request.decision_id.as_deref().unwrap_or_default())
        .with_hold_wait_max_s(0);
        if !run.binding.engine.local && self.budget.enabled() {
            let attribution = Attribution::default();
            let check = attribution.request(
                budget::mint_request_id(),
                run.budget_cost,
                run.request.decision_id.clone(),
            );
            let key = PendingKey::new(
                "media.stream_transcribe",
                &run.key.0,
                &run.key.1,
                &run.request,
                &attribution,
            )?;
            run.budget_hold = Some(
                match key
                    .start_live(
                        &self.inputs.store,
                        self.inputs.clock.as_ref(),
                        &self.budget,
                        check,
                    )
                    .await
                {
                    Ok(hold) => hold,
                    Err(error) => {
                        if let Some(accepted) = run.accepted.take() {
                            let _ = accepted.send(Err(error.clone()));
                        }
                        return Err(error);
                    }
                },
            );
            if *run.cancelled.borrow() {
                return Err(permanent("stream_closed"));
            }
        }
        // Even setup cancellation must let a completed admission be released.
        let mut admission = tokio::time::timeout(
            self.timeout(),
            self.inputs.routing.account_for(request.clone()),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|mut error| {
            if let Some(until) = error
                .detail
                .members
                .get("until_ms")
                .and_then(serde_json::Value::as_u64)
            {
                error.detail.retry_after_ms =
                    Some(until.saturating_sub(self.inputs.clock.now_ms()));
            }
            error
        })?;
        let cancelled = *run.cancelled.borrow();
        let mut setup_record_id = None;
        let mut setup_vendor_error = None;
        let setup = async {
            if cancelled {
                return Err(permanent("stream_closed"));
            }
            // A lapsed admission reads no key; the check repeats before the vendor connection.
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            self.permit_send(run.trust_id.as_deref()).await?;
            let credential = self
                .inputs
                .vault
                .get_scoped(&admission.account.credential_id)
                .await?;
            let policy = effective_key(&run.binding.engine.provider, &credential.descriptor)
                .map_err(|reason| {
                    scope_mismatch(match reason {
                        crate::vault::ScopeMismatch::NoHosts => "no_hosts",
                        crate::vault::ScopeMismatch::NoAuth => "no_auth",
                    })
                })?;
            let url = colliculus_engines::openai::stream::websocket_url(&run.base)
                .map_err(|error| refusal(outcome::failure(&error)))?;
            let allowed = reqwest::Url::parse(&url)
                .ok()
                .is_some_and(|url| url.host_str().is_some_and(|host| policy.allows_host(host)));
            if !allowed {
                return Err(scope_mismatch("host_not_allowed"));
            }
            // Asked again after the key read, and before the usage record, so
            // a refused stream leaves none.
            self.permit_send(run.trust_id.as_deref()).await?;
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            let now = self.inputs.clock.now_ms();
            let mut usage = UsageRecord::new(
                uuid::Uuid::new_v4().to_string(),
                run.key.0.clone(),
                run.binding.engine.provider.clone(),
                run.binding.engine.model.clone(),
                ChargeBasis::Vendor,
                UsageStatus::Cancelled,
            )
            .with_stream_id(run.key.1.clone())
            .with_decision_id(run.request.decision_id.clone().unwrap_or_default())
            .with_credential_ref(admission.account.credential_id.clone())
            .with_times(now, now);
            usage.caller =
                colliculus_core::usage::caller_attribution(run.request.agent_id.clone(), None);
            usage.budget_request_id = run
                .budget_hold
                .as_ref()
                .and_then(LiveHold::usage_id)
                .map(str::to_owned);
            let record = self
                .store
                .begin_stream(usage, admission.clone(), run.base.clone())?;
            setup_record_id = Some(record.usage.record_id.clone());
            let adapter = run.adapter.clone();
            let open = adapter.open(StreamEngineRequest {
                base_url: run.base.clone(),
                credential: EngineCredential::new(
                    credential.credential.expose().to_vec(),
                    policy.auth,
                    policy.invalid_key,
                ),
            });
            tokio::pin!(open);
            let mut lease = Lease::new(&admission, self.inputs.clock.now_ms());
            let session = loop {
                let now = self.inputs.clock.now_ms();
                if now >= admission.pin.lease_valid_until_ms {
                    return Err(lapsed(lease.last_code.as_deref()));
                }
                if now >= lease.renew_at {
                    let mut renew = request
                        .clone()
                        .with_mode(AccountMode::Renew)
                        .with_expected_pin(ExpectedPin {
                            id: admission.pin.id.clone(),
                            generation: admission.pin.generation,
                        });
                    renew.decision_id = None;
                    lease.sequence += 1;
                    renew.admission_id =
                        format!("{}/renew/{}", request.admission_id, lease.sequence);
                    let remaining = Duration::from_millis(
                        admission.pin.lease_valid_until_ms.saturating_sub(now),
                    );
                    match tokio::time::timeout(remaining, self.inputs.routing.account_for(renew))
                        .await
                    {
                        Ok(Ok(mut renewed))
                            if renewed.account == admission.account
                                && self.inputs.clock.now_ms()
                                    < admission.pin.lease_valid_until_ms =>
                        {
                            renewed.admission.id = request.admission_id.clone();
                            self.store.update_admission(
                                &record.usage.record_id,
                                renewed.clone(),
                                lease.sequence,
                            )?;
                            admission = renewed;
                            let sequence = lease.sequence;
                            lease = Lease::new(&admission, self.inputs.clock.now_ms());
                            lease.sequence = sequence;
                        }
                        Ok(Err(error)) => {
                            lease.last_code = Some(
                                error
                                    .detail
                                    .members
                                    .get("routing_code")
                                    .and_then(serde_json::Value::as_str)
                                    .unwrap_or(&error.code)
                                    .to_owned(),
                            );
                            lease.renew_at =
                                now.saturating_add(self.inputs.config.renewal_retry_ms.max(1));
                        }
                        _ => return Err(lapsed(None)),
                    }
                    continue;
                }
                tokio::select! {
                    result = &mut open => break result.map_err(|error| {
                        let refused = refusal(outcome::failure(&error));
                        setup_vendor_error = Some(error);
                        refused
                    })?,
                    _ = tokio::time::sleep(Duration::from_millis(lease.renew_at.saturating_sub(now).clamp(1, 100))) => {},
                }
            };
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            self.store.mark_stream_started(&record.usage.record_id)?;
            Ok((record, session, lease))
        };
        let setup = tokio::select! {
            result = tokio::time::timeout(self.timeout(), setup) => result.unwrap_or_else(|_| Err(unavailable())),
            _ = run.cancelled.changed() => Err(permanent("stream_closed")),
        };
        let (record, mut session, mut lease) =
            match setup {
                Ok(value) => value,
                Err(error) => {
                    if let Some(vendor_error) = setup_vendor_error {
                        run.vendor_failure(&admission, &vendor_error, self.inputs.clock.now_ms());
                    }
                    let pending = run.routing_failure.take();
                    let cleanup = setup_record_id.as_deref().zip(pending.as_ref()).and_then(
                        |(id, failure)| {
                            self.store
                                .finish_stream_setup_with_failure(
                                    id,
                                    failure.clone(),
                                    self.inputs.clock.now_ms(),
                                )
                                .ok()
                        },
                    );
                    drop(run._permit.take());
                    if let Some(record) = cleanup {
                        self.release_record(record, None);
                    } else {
                        if setup_record_id.is_some() {
                            let _ = self.store.discard_stream_setup(&run.key.0, &run.key.1);
                        }
                        self.release(admission, pending);
                    }
                    if let Some(accepted) = run.accepted.take() {
                        let _ = accepted.send(Err(error.clone()));
                    }
                    if run.live.audio.lock().unwrap().has_frames()
                        && matches!(error.code.as_str(), "routing_refused" | "admission_lapsed")
                    {
                        return Ok(StreamAnswer::Failure(StreamFailure::new(
                            vec![],
                            outcome::refusal(error),
                        )));
                    }
                    return Err(error);
                }
            };
        run.live.ready.store(true, Ordering::Release);
        if let Some(hold) = &mut run.budget_hold {
            hold.admitted(&admission.account.credential_id, self.inputs.clock.now_ms());
        }
        if let Some(accepted) = run.accepted.take() {
            let _ = accepted.send(Ok(()));
        }
        let delivery = super::super::observations::Observations::new(&self.inputs);
        let mut started = record.clone();
        // Setup may have renewed while the vendor connection was pending.
        started.admission = admission.clone();
        let start = StartReport::default();
        let start_report = start.clone();
        self.spawn(async move { delivery.start(&started, start_report).await });
        let mut failure = self
            .read(
                &mut run,
                &record,
                &request,
                &mut admission,
                &mut lease,
                session.as_mut(),
            )
            .await;
        // end_input can read vendor frames while deciding whether a commit is needed.
        // Account for queued usage even when the end write itself fails.
        for _ in 0..1024 {
            match session.next_update().now_or_never() {
                Some(Some(StreamUpdate::Usage(measurements))) => {
                    if let Err(error) = self
                        .store
                        .record_usage(&record.usage.record_id, &measurements)
                    {
                        failure.get_or_insert_with(|| outcome::refusal(error));
                        break;
                    }
                }
                Some(Some(StreamUpdate::Event(event))) => {
                    if let Err(error) = run.emit(event) {
                        failure.get_or_insert(error);
                        break;
                    }
                }
                _ => break,
            }
        }
        run.live.audio.lock().unwrap().close();
        let report = session.report();
        drop(session);
        if run.segments.is_empty() {
            for segment in &report.segments {
                if let Err(error) = run.emit(StreamEvent::final_segment(segment.clone())) {
                    failure.get_or_insert(error);
                    break;
                }
            }
        }
        let failure = failure
            .or_else(|| {
                report
                    .failure
                    .as_ref()
                    .map(|error| run.vendor_failure(&admission, error, self.inputs.clock.now_ms()))
            })
            .or_else(|| {
                run.segments.is_empty().then(|| {
                    Failure::new(
                        "engine_empty_result".into(),
                        RefusalClass::Transient,
                        "engine returned no nonempty final".into(),
                    )
                })
            });
        // Vendor updates have already been persisted incrementally; the report repeats those totals.
        let status = if failure.is_some() {
            UsageStatus::Failed
        } else {
            UsageStatus::Done
        };
        let written = self.store.finish_stream_with_observation(
            &run.key.0,
            &run.key.1,
            status,
            failure.clone(),
            self.inputs.clock.now_ms(),
            run.routing_failure.clone(),
        );
        drop(run._permit.take());
        if let Some(hold) = run.budget_hold.take() {
            hold.release().await;
        }
        match written {
            Ok(written) => self.release_record(written, Some(start)),
            Err(error) => {
                let mut cleanup = record;
                cleanup.admission = admission;
                cleanup.admission_failure = run.routing_failure;
                self.release_record(cleanup, Some(start));
                return Err(error);
            }
        }
        self.answer(
            &run.key.0,
            match failure {
                Some(failure) => StreamAnswer::Failure(StreamFailure::new(run.segments, failure)),
                None => StreamAnswer::Success(StreamSuccess::new(run.segments, false)),
            },
        )
        .await
    }

    async fn read(
        &self,
        run: &mut Run,
        record: &Record,
        request: &AccountForRequest,
        admission: &mut AccountForAnswer,
        lease: &mut Lease,
        session: &mut dyn StreamSession,
    ) -> Option<Failure> {
        let mut ending = false;
        let mut end_deadline = None;
        // Set when this module ends the stream itself, by the spending limit
        // or by a withdrawn catalog.
        let mut stop_failure = None;
        let live = run.live.clone();
        let cancelled = || {
            Some(Failure::new(
                "cancelled".into(),
                RefusalClass::Permanent,
                "stream caller closed".into(),
            ))
        };
        loop {
            // Frames that wait for the provider must not keep a cancelled stream going.
            if *run.cancelled.borrow() {
                return stop_failure.or_else(cancelled);
            }
            let now = self.inputs.clock.now_ms();
            if now >= admission.pin.lease_valid_until_ms {
                if stop_failure.is_some() {
                    return stop_failure;
                }
                return Some(outcome::refusal(lapsed(lease.last_code.as_deref())));
            }
            if !ending {
                let mut stop = self
                    .inputs
                    .catalog
                    .withdrawn()
                    .then(crate::realtime::withdrawn_failure);
                if let Some(hold) = run
                    .budget_hold
                    .as_mut()
                    .filter(|hold| stop.is_none() && hold.due(now))
                {
                    match hold.extend(now).await {
                        Ok(Some(id)) => {
                            if let Err(error) = self
                                .store
                                .record_budget_request_id(&record.usage.record_id, id)
                            {
                                return Some(outcome::refusal(error));
                            }
                        }
                        Ok(None) => {}
                        Err(limit) => {
                            stop = Some(budget::failure(&limit, self.inputs.clock.now_ms()));
                        }
                    }
                }
                if let Some(failure) = stop {
                    // Stop accepting audio, but flush final text from audio
                    // the vendor already received before closing the session.
                    ending = true;
                    run.live.audio.lock().unwrap().close();
                    let grace = self.timeout().min(Duration::from_secs(5));
                    let deadline = tokio::time::Instant::now() + grace;
                    if !matches!(
                        tokio::time::timeout_at(deadline, session.end_input()).await,
                        Ok(Ok(()))
                    ) {
                        return Some(failure);
                    }
                    stop_failure = Some(failure);
                    end_deadline = Some(deadline);
                }
            }
            if stop_failure.is_none() && now >= lease.renew_at {
                let mut renewal = request
                    .clone()
                    .with_mode(AccountMode::Renew)
                    .with_expected_pin(ExpectedPin {
                        id: admission.pin.id.clone(),
                        generation: admission.pin.generation,
                    });
                lease.sequence += 1;
                renewal.decision_id = None;
                renewal.admission_id = format!("{}/renew/{}", request.admission_id, lease.sequence);
                let remaining =
                    Duration::from_millis(admission.pin.lease_valid_until_ms.saturating_sub(now));
                match tokio::time::timeout(remaining, self.inputs.routing.account_for(renewal))
                    .await
                {
                    Ok(Ok(mut renewed))
                        if self.inputs.clock.now_ms() < admission.pin.lease_valid_until_ms
                            && renewed.account == admission.account =>
                    {
                        renewed.admission.id = request.admission_id.clone();
                        if let Err(error) = self.store.update_admission(
                            &record.usage.record_id,
                            renewed.clone(),
                            lease.sequence,
                        ) {
                            return Some(outcome::refusal(error));
                        }
                        *admission = renewed;
                        let sequence = lease.sequence;
                        *lease = Lease::new(admission, self.inputs.clock.now_ms());
                        lease.sequence = sequence;
                    }
                    result => {
                        lease.last_code = match result {
                            Ok(Err(error)) => Some(
                                error
                                    .detail
                                    .members
                                    .get("routing_code")
                                    .and_then(serde_json::Value::as_str)
                                    .unwrap_or(&error.code)
                                    .to_owned(),
                            ),
                            _ => None,
                        };
                        lease.renew_at = self
                            .inputs
                            .clock
                            .now_ms()
                            .saturating_add(self.inputs.config.renewal_retry_ms.max(1));
                    }
                }
                continue;
            }
            let changed = live.changed.notified();
            let frame = if ending {
                None
            } else {
                run.live.audio.lock().unwrap().pop()
            };
            if let Some(frame) = frame {
                let result = if let Some(limit) = frame.crossed {
                    Err(too_large(limit))
                } else if let Some(data) = &frame.data {
                    // A write that has begun is never cancelled for something
                    // else: half a frame would break the provider's connection.
                    tokio::time::timeout(self.timeout(), session.append_audio(data))
                        .await
                        .map_err(|_| unavailable())
                        .and_then(|result| {
                            result.map_err(|error| {
                                refusal(run.vendor_failure(
                                    admission,
                                    &error,
                                    self.inputs.clock.now_ms(),
                                ))
                            })
                        })
                } else {
                    ending = true;
                    end_deadline = Some(tokio::time::Instant::now() + self.timeout());
                    tokio::time::timeout(self.timeout(), session.end_input())
                        .await
                        .map_err(|_| unavailable())
                        .and_then(|result| {
                            result.map_err(|error| {
                                refusal(run.vendor_failure(
                                    admission,
                                    &error,
                                    self.inputs.clock.now_ms(),
                                ))
                            })
                        })
                };
                let failure = result.as_ref().err().cloned();
                if let Some(reply) = frame.reply {
                    let _ = reply.send(result);
                    run.live.audio.lock().unwrap().answered();
                }
                if let Some(error) = failure {
                    return Some(outcome::refusal(error));
                }
                if ending {
                    run.live.audio.lock().unwrap().close();
                }
                // A caller can keep the next frame ready at all times, so what
                // the provider has sent meanwhile is taken between two frames.
                for _ in 0..UPDATES_BETWEEN_FRAMES {
                    let Some(update) = session.next_update().now_or_never() else {
                        break;
                    };
                    if let ControlFlow::Break(failure) =
                        self.take_update(run, record, admission, &stop_failure, update)
                    {
                        return failure;
                    }
                }
                continue;
            }
            let wait = Duration::from_millis(
                lease
                    .renew_at
                    .min(admission.pin.lease_valid_until_ms)
                    .saturating_sub(now)
                    .clamp(1, 1000),
            );
            let deadline = end_deadline
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86400));
            tokio::select! {
                _ = run.cancelled.changed() => return stop_failure.or_else(cancelled),
                _ = changed, if !ending => {},
                _ = tokio::time::sleep(wait) => {},
                _ = tokio::time::sleep_until(deadline), if ending => return stop_failure.or_else(|| Some(outcome::refusal(unavailable()))),
                update = session.next_update() => {
                    if let ControlFlow::Break(failure) =
                        self.take_update(run, record, admission, &stop_failure, update)
                    {
                        return failure;
                    }
                }
            }
        }
    }

    /// Passes on what the provider sent. Breaks with the failure, if any, when
    /// it was the last update. A stream this module ends itself, for
    /// `stop_failure`, keeps that failure whatever its provider says.
    fn take_update(
        &self,
        run: &mut Run,
        record: &Record,
        admission: &AccountForAnswer,
        stop_failure: &Option<Failure>,
        update: Option<StreamUpdate>,
    ) -> ControlFlow<Option<Failure>> {
        let stopped = || stop_failure.clone();
        let failure = match update {
            Some(StreamUpdate::Event(event)) => match run.emit(event) {
                Ok(()) => return ControlFlow::Continue(()),
                Err(error) => stopped().or(Some(error)),
            },
            Some(StreamUpdate::Usage(measurements)) => {
                match self
                    .store
                    .record_usage(&record.usage.record_id, &measurements)
                {
                    Ok(_) => return ControlFlow::Continue(()),
                    Err(error) => stopped().or_else(|| Some(outcome::refusal(error))),
                }
            }
            Some(StreamUpdate::Finished(report)) => stopped().or_else(|| {
                report
                    .failure
                    .as_ref()
                    .map(|error| run.vendor_failure(admission, error, self.inputs.clock.now_ms()))
            }),
            None => stopped().or_else(|| Some(outcome::refusal(unavailable()))),
        };
        ControlFlow::Break(failure)
    }
}

struct Lease {
    renew_at: u64,
    sequence: u64,
    last_code: Option<String>,
}
impl Lease {
    fn new(admission: &AccountForAnswer, now: u64) -> Self {
        Self {
            renew_at: now
                .saturating_add(admission.pin.lease_valid_until_ms.saturating_sub(now) / 2)
                .max(now.saturating_add(1)),
            sequence: 0,
            last_code: None,
        }
    }
}

fn scope_mismatch(reason: &str) -> Refusal {
    let mut error = permanent("credential_scope_mismatch");
    error.detail.members.insert("reason".into(), reason.into());
    error
}

fn lapsed(code: Option<&str>) -> Refusal {
    let mut error = unavailable();
    error.code = if code.is_some() {
        "routing_refused"
    } else {
        "admission_lapsed"
    }
    .into();
    if let Some(code) = code {
        error
            .detail
            .members
            .insert("routing_code".into(), code.into());
    }
    error
}
