use super::*;
use crate::{
    attempt::outcome,
    causes::Progress,
    realtime::{admission_lapsed, audio::too_large, lapse_failure, routing_code},
    service::Handler,
};
use colliculus_core::{
    budget::{self, LiveHold, LiveKeyCheck},
    jobs::PendingKey,
    routing::other_key,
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
    pub bias_applied: Option<BiasApplied>,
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
    pub attribution: Attribution,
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

    pub(super) async fn run(&self, mut run: Run, lane: Lane) -> Result<StreamAnswer, Refusal> {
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
            let binding = &run.binding;
            let key = self
                .budget
                .only_key(&binding.engine.provider, &binding.account_provider);
            let check = run
                .attribution
                .request(
                    budget::mint_request_id(),
                    run.budget_cost,
                    run.request.decision_id.clone(),
                )
                .with_outage_allowance(true)
                .with_key(key);
            let key = PendingKey::live(
                "media.stream_transcribe",
                &run.key.0,
                None,
                &run.request.model,
            )?;
            let until = Instant::now() + budget::LIVE_START_WAIT;
            let checked = tokio::select! {
                biased;
                _ = run.cancelled.wait_for(|cancelled| *cancelled) => return Err(permanent("stream_closed")),
                result = key.start_live(
                        &self.inputs.store,
                        self.inputs.clock.as_ref(),
                        &self.budget,
                        check,
                        until,
                    ) => result,
            };
            run.budget_hold = Some(match checked {
                Ok(hold) => hold,
                Err(error) => {
                    if let Some(accepted) = run.accepted.take() {
                        let _ = accepted.send(Err(error.clone()));
                    }
                    return Err(error);
                }
            });
            if *run.cancelled.borrow() {
                return Err(permanent("stream_closed"));
            }
        }
        if run._permit.is_none() {
            match lane.acquire() {
                Ok(permit) => run._permit = Some(permit),
                Err(error) => {
                    if let Some(accepted) = run.accepted.take() {
                        let _ = accepted.send(Err(error.clone()));
                    }
                    return Err(error);
                }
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
                return Err(admission_lapsed());
            }
            self.permit_send(run.trust_id.as_deref()).await?;
            if let Some(hold) = &mut run.budget_hold {
                let until = hold.key_check_deadline();
                let routing = &self.inputs.routing;
                let clock = self.inputs.clock.as_ref();
                other_key::check(
                    &mut LiveKeyCheck(hold, clock),
                    routing.as_ref(),
                    clock,
                    &mut admission,
                    until,
                    |replacement| {
                        super::super::observations::take_replacement(
                            &self.inputs,
                            request.clone(),
                            replacement,
                            |task| self.spawn(task),
                        )
                    },
                    |old, can_release, until| {
                        super::super::observations::retire_unused(
                            &self.inputs,
                            old,
                            can_release,
                            until,
                            |task| self.spawn(task),
                        )
                    },
                )
                .await?;
            }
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
            if !policy.allows_url(&url) {
                return Err(scope_mismatch("host_not_allowed"));
            }
            // Asked again after the key read, and before the usage record, so
            // a refused stream leaves none.
            self.permit_send(run.trust_id.as_deref()).await?;
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(admission_lapsed());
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
            usage.caller = colliculus_core::usage::caller_attribution(
                run.request.agent_id.clone(),
                None,
                Some(cortexkit_role_media::usage::UsagePurpose::Dictation),
            );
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
            let open = async {
                if let Some(hold) = &mut run.budget_hold {
                    hold.mark_provider_send();
                }
                adapter
                    .open(StreamEngineRequest {
                        base_url: run.base.clone(),
                        credential: EngineCredential::new(
                            credential.credential.expose().to_vec(),
                            policy.auth,
                            policy.invalid_key,
                        ),
                    })
                    .await
            };
            tokio::pin!(open);
            let mut lease = Lease::new(&admission, self.inputs.clock.now_ms());
            let session = loop {
                let now = self.inputs.clock.now_ms();
                if now >= admission.pin.lease_valid_until_ms {
                    return Err(refusal(lapse_failure(lease.last_code.as_deref())));
                }
                if now >= lease.renew_at {
                    self.renew(
                        &request,
                        &record.usage.record_id,
                        &mut admission,
                        &mut lease,
                        u64::MAX,
                    )
                    .await?;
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
                return Err(refusal(lapse_failure(lease.last_code.as_deref())));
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
                        return Ok(Handler::stream_failure_answer(
                            vec![],
                            outcome::refusal(error),
                            &run.binding.engine,
                            if setup_record_id.is_none() {
                                Progress::NotSent
                            } else {
                                Progress::Unspecified
                            },
                        ));
                    }
                    return Err(error);
                }
            };
        run.live.ready.store(true, Ordering::Release);
        if let Some(hold) = &mut run.budget_hold {
            hold.admitted(self.inputs.clock.now_ms());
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
                // Decorate before sizing the reply: the output object, if any,
                // is the stream's answer too.
                Some(failure) => Handler::stream_failure_answer(
                    run.segments,
                    failure,
                    &run.binding.engine,
                    Progress::Running,
                ),
                None => {
                    let mut answer = StreamSuccess::new(run.segments, false);
                    answer.bias_applied = run.bias_applied;
                    StreamAnswer::Success(answer)
                }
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
                return Some(lapse_failure(lease.last_code.as_deref()));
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
                    // If the spending tracker grants a hold that nobody waits for any
                    // more, that hold expires there by itself.
                    let extension = hold.extend(now);
                    let Some(extended) = unless_cancelled(&mut run.cancelled, extension).await
                    else {
                        return cancelled();
                    };
                    match extended {
                        Ok(Some(id)) => {
                            if let Err(error) = self
                                .store
                                .record_budget_request_id(&record.usage.record_id, id)
                            {
                                return Some(outcome::refusal(error));
                            }
                            continue;
                        }
                        Ok(None) => continue,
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
                    let end = tokio::time::timeout_at(deadline, session.end_input());
                    if !matches!(
                        unless_cancelled(&mut run.cancelled, end).await,
                        Some(Ok(Ok(())))
                    ) {
                        return Some(failure);
                    }
                    stop_failure = Some(failure);
                    end_deadline = Some(deadline);
                }
            }
            let budget_at = run
                .budget_hold
                .as_ref()
                .filter(|_| !ending)
                .map_or(u64::MAX, budget::LiveHold::next_at_ms);
            if stop_failure.is_none() && now >= lease.renew_at {
                let renewal = self.renew(
                    request,
                    &record.usage.record_id,
                    admission,
                    lease,
                    budget_at,
                );
                match unless_cancelled(&mut run.cancelled, renewal).await {
                    None => return cancelled(),
                    Some(Err(error)) => return Some(outcome::refusal(error)),
                    Some(Ok(())) => {}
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
                } else {
                    let write = async {
                        match &frame.data {
                            Some(data) => session.append_audio(data).await,
                            None => session.end_input().await,
                        }
                    };
                    if frame.data.is_none() {
                        ending = true;
                        end_deadline = Some(tokio::time::Instant::now() + self.timeout());
                    }
                    // Only the caller's cancellation interrupts a write, because half a
                    // frame breaks the provider's connection. A cancelled stream closes
                    // it anyway; in every other case its last words still come over it.
                    let write = tokio::time::timeout(self.timeout(), write);
                    match unless_cancelled(&mut run.cancelled, write).await {
                        None => return cancelled(),
                        Some(Err(_)) => Err(unavailable()),
                        Some(Ok(written)) => written.map_err(|error| {
                            refusal(run.vendor_failure(
                                admission,
                                &error,
                                self.inputs.clock.now_ms(),
                            ))
                        }),
                    }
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
                    .min(budget_at)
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

    /// Asks routing to renew the stream's permission. If it doesn't, the stream goes
    /// on with the one it has, and asks again after the retry interval. Fails only
    /// if a new permission can't be saved.
    async fn renew(
        &self,
        request: &AccountForRequest,
        record_id: &str,
        admission: &mut AccountForAnswer,
        lease: &mut Lease,
        budget_at: u64,
    ) -> Result<(), Refusal> {
        let valid_until = admission.pin.lease_valid_until_ms;
        let mut renewal = request
            .clone()
            .with_mode(AccountMode::Renew)
            .with_expected_pin(ExpectedPin {
                id: admission.pin.id.clone(),
                generation: admission.pin.generation,
            });
        lease.sequence += 1;
        renewal.decision_id = None;
        // Another key may have taken over, so this isn't always the id in `request`.
        let original = admission.admission.id.clone();
        renewal.admission_id = format!("{original}/renew/{}", lease.sequence);
        let remaining = Duration::from_millis(
            valid_until
                .min(budget_at)
                .saturating_sub(self.inputs.clock.now_ms()),
        );
        let answer =
            tokio::time::timeout(remaining, self.inputs.routing.account_for(renewal)).await;
        let now = self.inputs.clock.now_ms();
        match answer {
            Ok(Ok(mut renewed)) if now < valid_until && renewed.account == admission.account => {
                renewed.admission.id = original;
                self.store
                    .update_admission(record_id, renewed.clone(), lease.sequence)?;
                *admission = renewed;
                *lease = Lease {
                    sequence: lease.sequence,
                    ..Lease::new(admission, now)
                };
                return Ok(());
            }
            // Kept until a renewal succeeds: if none does, this is why the stream ends.
            Ok(Err(error)) => {
                if let Some(code) = routing_code(&error) {
                    lease.last_code = Some(code);
                }
            }
            _ => {}
        }
        lease.renew_at = now.saturating_add(self.inputs.config.renewal_retry_ms.max(1));
        Ok(())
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

/// What `work` gives, or None as soon as the caller cancels the stream.
async fn unless_cancelled<T>(
    cancelled: &mut watch::Receiver<bool>,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = cancelled.changed() => None,
        result = work => Some(result),
    }
}

struct Lease {
    renew_at: u64,
    sequence: u64,
    /// Routing's reason for its last refusal to renew this permission.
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
