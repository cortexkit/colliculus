use super::*;
use crate::attempt::outcome;
use cortexkit_role_routing::account::{AccountMode, ExpectedPin};
use futures_util::FutureExt;

pub(super) struct Run {
    pub key: (String, String),
    pub request: StreamRequest,
    pub engine: Engine,
    pub base: String,
    pub adapter: Arc<dyn StreamEngine>,
    pub live: Arc<Live>,
    pub cancelled: watch::Receiver<bool>,
    pub events: mpsc::UnboundedSender<StreamEvent>,
    pub _permit: Option<Permit>,
}

impl Streams {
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
            &run.engine.provider,
            &run.engine.model,
            conversation,
            &admission_id,
        )
        .with_decision_id(run.request.decision_id.as_deref().unwrap_or_default())
        .with_hold_wait_max_s(0);
        // Even setup cancellation must let a completed admission be released.
        let mut admission = tokio::time::timeout(
            self.timeout(),
            self.inputs.routing.account_for(request.clone()),
        )
        .await
        .map_err(|_| unavailable())??;
        let cancelled = *run.cancelled.borrow();
        let setup = async {
            if cancelled {
                return Err(permanent("stream_closed"));
            }
            // A lapsed admission reads no key; the check repeats before the vendor connection.
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            let credential = self
                .inputs
                .vault
                .get_scoped(&admission.account.credential_id)
                .await?;
            let policy =
                effective_key(&run.engine.provider, &credential.descriptor).map_err(|reason| {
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
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            let now = self.inputs.clock.now_ms();
            let usage = UsageRecord::new(
                uuid::Uuid::new_v4().to_string(),
                run.key.0.clone(),
                run.engine.provider.clone(),
                run.engine.model.clone(),
                ChargeBasis::Vendor,
                UsageStatus::Cancelled,
            )
            .with_stream_id(run.key.1.clone())
            .with_decision_id(run.request.decision_id.clone().unwrap_or_default())
            .with_credential_ref(admission.account.credential_id.clone())
            .with_times(now, now);
            let record = self
                .store
                .begin_stream(usage, admission.clone(), run.base.clone())?;
            let session = run
                .adapter
                .open(StreamEngineRequest {
                    base_url: run.base.clone(),
                    credential: EngineCredential::new(
                        credential.credential.expose().to_vec(),
                        policy.auth,
                        policy.invalid_key,
                    ),
                })
                .await
                .map_err(|error| refusal(outcome::failure(&error)))?;
            if self.inputs.clock.now_ms() >= admission.pin.admission_valid_until_ms {
                return Err(lapsed(None));
            }
            self.store.mark_stream_started(&record.usage.record_id)?;
            Ok((record, session))
        };
        let setup = tokio::select! {
            result = tokio::time::timeout(self.timeout(), setup) => result.unwrap_or_else(|_| Err(unavailable())),
            _ = run.cancelled.changed() => Err(permanent("stream_closed")),
        };
        let (record, mut session) = match setup {
            Ok(value) => value,
            Err(error) => {
                let _ = self.store.discard_stream_setup(&run.key.0, &run.key.1);
                drop(run._permit.take());
                self.release(&admission).await;
                return Err(error);
            }
        };
        run.live.ready.store(true, Ordering::Release);
        let start = AccountObserveRequest::new(
            format!("{admission_id}/started"),
            ObserveKind::AdmissionStarted,
        )
        .with_admission_id(&admission_id)
        .with_observed_at_ms(self.inputs.clock.now_ms());
        let _ =
            tokio::time::timeout(self.timeout(), self.inputs.routing.account_observe(start)).await;
        let mut lease = Lease::new(&admission, self.inputs.clock.now_ms());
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
                        failure = Some(outcome::refusal(error));
                        break;
                    }
                }
                Some(Some(StreamUpdate::Event(event))) => {
                    let _ = run.events.send(event);
                }
                _ => break,
            }
        }
        run.live.ready.store(false, Ordering::Release);
        run.live.audio.lock().unwrap().close();
        let report = session.report();
        let failure = failure
            .or_else(|| report.failure.as_ref().map(outcome::failure))
            .or_else(|| {
                report.segments.is_empty().then(|| {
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
        let written = self.store.finish_stream(
            &run.key.0,
            &run.key.1,
            status,
            failure.clone(),
            self.inputs.clock.now_ms(),
        );
        drop(run._permit.take());
        self.release(&admission).await;
        let written = written?;
        self.store.clear_cleanup(&written.usage.record_id)?;
        self.answer(
            &run.key.0,
            match failure {
                Some(failure) => {
                    StreamAnswer::Failure(StreamFailure::new(report.segments, failure))
                }
                None => StreamAnswer::Success(StreamSuccess::new(report.segments, false)),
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
        let mut bytes = 0u64;
        let mut ending = false;
        let mut end_deadline = None;
        loop {
            let now = self.inputs.clock.now_ms();
            if now >= admission.pin.lease_valid_until_ms {
                return Some(outcome::refusal(lapsed(lease.last_code.as_deref())));
            }
            if now >= lease.renew_at {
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
                            Ok(Err(error)) => Some(error.code),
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
            let changed = run.live.changed.notified();
            let frame = if ending {
                None
            } else {
                run.live.audio.lock().unwrap().pop()
            };
            if let Some(frame) = frame {
                let result = if let Some(data) = &frame.data {
                    let next = bytes.saturating_add(data.len() as u64);
                    if run.engine.max_input_bytes.is_some_and(|max| next > max)
                        || run
                            .engine
                            .max_duration_ms
                            .is_some_and(|max| u128::from(next) * 1000 > u128::from(max) * 48000)
                    {
                        Err(permanent("input_too_large"))
                    } else {
                        bytes = next;
                        tokio::time::timeout(self.timeout(), session.append_audio(data))
                            .await
                            .map_err(|_| unavailable())
                            .and_then(|result| {
                                result.map_err(|error| refusal(outcome::failure(&error)))
                            })
                    }
                } else {
                    ending = true;
                    end_deadline = Some(tokio::time::Instant::now() + self.timeout());
                    tokio::time::timeout(self.timeout(), session.end_input())
                        .await
                        .map_err(|_| unavailable())
                        .and_then(|result| {
                            result.map_err(|error| refusal(outcome::failure(&error)))
                        })
                };
                let failure = result.as_ref().err().cloned();
                let _ = frame.reply.send(result);
                run.live.audio.lock().unwrap().answered();
                if let Some(error) = failure {
                    return Some(outcome::refusal(error));
                }
                if ending {
                    run.live.audio.lock().unwrap().close();
                }
                continue;
            }
            let wait = Duration::from_millis(
                lease
                    .renew_at
                    .min(admission.pin.lease_valid_until_ms)
                    .saturating_sub(now)
                    .min(1000),
            );
            let deadline = end_deadline
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86400));
            tokio::select! {
                _ = run.cancelled.changed() => return Some(Failure::new("cancelled".into(), RefusalClass::Permanent, "stream caller closed".into())),
                _ = changed, if !ending => {},
                _ = tokio::time::sleep(wait) => {},
                _ = tokio::time::sleep_until(deadline), if ending => return Some(outcome::refusal(unavailable())),
                update = session.next_update() => match update {
                    Some(StreamUpdate::Event(event)) => { let _ = run.events.send(event); },
                    Some(StreamUpdate::Usage(measurements)) => {
                        if let Err(error) = self.store.record_usage(&record.usage.record_id, &measurements) { return Some(outcome::refusal(error)); }
                    }
                    Some(StreamUpdate::Finished(report)) => return report.failure.as_ref().map(outcome::failure),
                    None => return Some(outcome::refusal(unavailable())),
                }
            }
        }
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
