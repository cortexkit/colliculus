//! A first `realtime.token` request for an `openai_live` call: the checks in
//! the contract's pinned order, the spend hold, the quick-question session,
//! routing admission, the reserved record, the vendor create, the attach
//! commit and the join of the server connection.

use super::super::claims::{check_protocol, TokenInput};
use super::{
    answer, binding, context::LiveStart, driver, ending::failure_of, offer_digest, LiveCall, *,
};
use crate::realtime::observations::Observations;
use colliculus_core::realtime::{call_record_id, OpenaiLiveAnswer, OpenaiLiveEnd, OpenaiLiveSetup};
use colliculus_engines::openai_live::{
    create_url, join_url, CreateError, CreateRequest, JoinRequest, LiveConnection,
};
use cortexkit_role_media::usage::{UsageCaller, UsagePurpose};

/// How long the server connection may take to join, retries included,
/// before the call is given up (OpenAI's sideband guide: retry briefly).
pub(super) const JOIN_WINDOW: Duration = Duration::from_secs(5);
const JOIN_FIRST_RETRY: Duration = Duration::from_millis(250);

/// The refusal for the caller, and for the log the code of the last attempt if it's
/// known why OpenAI wasn't reached.
type JoinError = Box<(Refusal, Option<&'static str>)>;

/// The catalog facts a call needs before anything is held.
struct Target {
    provider: String,
    account_provider: String,
    entry: crate::catalog::CatalogEntry,
    base: String,
    /// The trust period `base` was read in.
    trust_id: Option<String>,
}

impl Calls {
    /// A first request for this call id, holding its claim with no call recorded.
    pub(in crate::realtime::calls) async fn fresh_openai_live(
        self: &Arc<Self>,
        principal: &str,
        input: &TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let request = &input.request;
        check_protocol(request, &CallProtocol::OpenAiLive)?;
        // A missing or malformed offer holds nothing and leaves the call id free.
        request
            .check_offer_sdp()
            .map_err(|_| cortexkit_role_media::errors::offer_sdp_invalid())?;
        let ttl_ms = input.ttl_ms.ok_or_else(storage)?;
        let engine = self.openai_live_engine()?;
        let target = self.openai_live_target()?;
        let (record, start) = self.begin_openai_live(principal, input, &target).await?;
        let attached = self
            .create_openai_live(&record, &engine, &start, input, target.trust_id)
            .await?;
        answer(
            &attached,
            binding(&attached)?.attached.as_ref().ok_or_else(storage)?,
            ttl_ms,
        )
    }

    /// Row, the person's privacy choice, catalog entry, prices and declared
    /// credential binding.
    fn openai_live_target(&self) -> Result<Target, Refusal> {
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| row.family == Family::OpenaiLive && row.engine.model == MODEL)
            .ok_or_else(|| unsupported("model"))?;
        self.check_privacy(row.engine.local)?;
        let provider = row.engine.provider.clone();
        let declared = self
            .inputs
            .declared
            .read()
            .map_err(|_| unavailable())?
            .iter()
            .find(|binding| binding.engine == row.engine)
            .cloned();
        let entry = self
            .inputs
            .catalog
            .record(&provider, MODEL)
            .map_err(|error| tokens::availability(error.reason()))?
            .ok_or_else(|| tokens::availability("no_catalog"))?;
        let trust_id = entry.trust_id;
        let CatalogValue::Entry(entry) = entry.value else {
            return Err(tokens::availability("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(tokens::availability("unpriced"));
        }
        let declared = declared.ok_or_else(|| self.unoffered_refusal(row))?;
        let base = entry
            .wire_api
            .clone()
            .filter(|base| create_url(base).is_ok())
            .ok_or_else(|| tokens::availability("no_catalog"))?;
        Ok(Target {
            provider,
            account_provider: declared.account_provider,
            entry,
            base,
            trust_id,
        })
    }

    /// Spend hold, quick-question session, call context, call slot and
    /// routing admission, then the reserved record. A refusal at any step
    /// releases what the steps before it took, and records nothing.
    async fn begin_openai_live(
        self: &Arc<Self>,
        principal: &str,
        input: &TokenInput,
        target: &Target,
    ) -> Result<(Record, LiveStart), Refusal> {
        let request = &input.request;
        let mut hold = tokio::select! {
            biased;
            _ = input.caller_left() => return Err(unavailable()),
            hold = self.reserve_token_budget(
                principal,
                request,
                &input.attribution,
                crate::budget::gpt_live_minute(&target.entry),
                self.budget
                    .only_key(&target.provider, &target.account_provider),
            ) => hold?,
        };
        let fork = match self.prepare_fork(&request.agent_id).await {
            Ok(fork) => fork,
            Err(error) => {
                release_hold(hold).await;
                return Err(error);
            }
        };
        let result = async {
            let start = tokio::time::timeout(
                self.timeout(),
                self.openai_live_start(
                    principal,
                    &input.agent,
                    request.languages.as_deref().unwrap_or_default(),
                    &request.call_id,
                ),
            )
            .await
            .map_err(|_| part_unavailable())??;
            let permit = input.lane.acquire()?;
            let record_id = call_record_id(principal, &request.call_id, &target.provider, MODEL);
            let (conversation, admission_id) = tokens::admission_ids(principal, &request.call_id);
            let route =
                AccountForRequest::new(&target.account_provider, MODEL, conversation, admission_id)
                    .with_decision_id(&request.decision_id)
                    .with_hold_wait_max_s(0);
            let mut admission = tokio::time::timeout(
                self.timeout(),
                self.inputs.routing.account_for(route.clone()),
            )
            .await
            .map_err(|_| part_unavailable())??;
            self.check_paying_key(&mut hold, &mut admission, &route, input)
                .await?;
            let now = self.now();
            let mut usage = UsageRecord::new(
                record_id,
                principal.into(),
                target.provider.clone(),
                MODEL.into(),
                ChargeBasis::Vendor,
                UsageStatus::Ended,
            )
            .with_call_id(request.call_id.clone())
            .with_decision_id(request.decision_id.clone())
            .with_caller(
                UsageCaller::new(Some(request.agent_id.clone()), input.device.clone())
                    .with_purpose(UsagePurpose::VoiceCall),
            )
            .with_credential_ref(admission.account.credential_id.clone())
            .with_times(now, now);
            usage.budget_request_id = hold
                .as_ref()
                .and_then(LiveHold::usage_id)
                .map(str::to_owned);
            let hold_id = hold.as_mut().and_then(LiveHold::take_hold);
            let setup = OpenaiLiveSetup {
                agent_id: request.agent_id.clone(),
                purpose: request.purpose.clone(),
                offer_sha256: offer_digest(request.offer_sdp.as_deref().unwrap_or_default()),
                fork: fork.record(),
                hold_id: hold_id.clone(),
            };
            let written = {
                let mut calls = self.openai_live.lock().unwrap();
                self.store
                    .begin_openai_live(usage, admission.clone(), target.base.clone(), setup)
                    .inspect(|record| {
                        // Later notes carry only what is newer than the start.
                        let mut fork = fork.clone();
                        fork.tail = front::Tail {
                            session: start.through_message.map(|_| fork.head.target.clone()),
                            through: start.through_message,
                            board_seq: start.board_seq,
                        };
                        calls.insert(
                            record.usage.record_id.clone(),
                            Arc::new(LiveCall::new(
                                permit,
                                hold.take(),
                                fork,
                                start.agent.clone(),
                                record,
                            )),
                        );
                    })
            };
            match written {
                Ok(record) => Ok((record, start)),
                Err(error) => {
                    self.release(admission);
                    if let Some(hold_id) = hold_id {
                        let _ = self
                            .budget
                            .release(&hold_id, colliculus_core::budget::ReleaseUse::NothingSent)
                            .await;
                    }
                    Err(error)
                }
            }
        }
        .await;
        if result.is_err() {
            self.end_fork(Some(fork)).await;
            release_hold(hold).await;
        }
        result
    }

    /// Runs with the record reserved: from here on the call id is consumed,
    /// and every failure ends the call.
    async fn create_openai_live(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn OpenaiLiveEngine>,
        start: &LiveStart,
        input: &TokenInput,
        trust_id: Option<String>,
    ) -> Result<Record, Refusal> {
        let request = &input.request;
        let key_use = KeyUse::Send(trust_id.as_deref());
        let offer_sdp = request.offer_sdp.as_deref().unwrap_or_default();
        let url = create_url(&record.base_url).map_err(|_| unavailable())?;
        let bound = record.admission.pin.admission_valid_until_ms;
        let left = Duration::from_millis(bound.saturating_sub(self.now()));
        let credential = tokio::time::timeout(
            left.min(self.timeout()),
            self.credential(
                &record.usage.provider,
                &record.admission.account.credential_id,
                &url,
                Some(bound),
                key_use,
            ),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()));
        let credential = match if self.now() >= bound {
            Err(crate::realtime::admission_lapsed())
        } else {
            credential
        } {
            Ok(credential) => credential,
            Err(error) => {
                let end = OpenaiLiveEnd {
                    failure: (error.code == "admission_lapsed").then(|| failure_of(error.clone())),
                    ..Default::default()
                };
                self.end_openai_live(record, end).await?;
                return Err(error);
            }
        };
        if input.caller_has_left() {
            self.end_openai_live(record, OpenaiLiveEnd::default())
                .await?;
            return Err(unavailable());
        }
        let created = engine
            .create(CreateRequest {
                base_url: &record.base_url,
                credential: &credential,
                instructions: &start.instructions,
                history: &start.history,
                voice: &start.voice,
                offer_sdp,
            })
            .await;
        drop(credential);
        let created = match created {
            Ok(created) => Some(created),
            Err(CreateError::Refused(error)) => {
                tracing::warn!(
                    call_id = request.call_id,
                    outcome = "refused",
                    "GPT-Live session create"
                );
                let end = OpenaiLiveEnd {
                    observation: outcome::account_failure(
                        &error,
                        &record.admission.admission.id,
                        self.now(),
                    ),
                    ..Default::default()
                };
                self.end_openai_live(record, end).await?;
                return Err(refusal(outcome::failure(&error)));
            }
            Err(CreateError::Unknown(error)) => {
                tracing::warn!(
                    call_id = request.call_id,
                    outcome = "unknown",
                    reason = error.fault(),
                    "GPT-Live session create"
                );
                None
            }
        };
        let session = created.map(|created| {
            (
                created.session_id,
                OpenaiLiveAnswer::new(created.answer_sdp.into_inner()),
            )
        });
        let attached = self.attach_openai_live(record, session)?;
        let session_id = binding(&attached)?
            .attached
            .as_ref()
            .and_then(|attached| attached.vendor_session_id.clone());
        let Some(session_id) = session_id else {
            // A session may exist but there is nothing to join or answer with.
            self.end_openai_live(&attached, failed_session()).await?;
            return Err(unavailable());
        };
        match self
            .join_openai_live(&attached, engine, &session_id, key_use)
            .await
        {
            Ok(()) => Ok(attached),
            Err(failed) => {
                let (error, fault) = *failed;
                tracing::warn!(
                    call_id = request.call_id,
                    outcome = "join_failed",
                    reason = fault,
                    "GPT-Live server connection"
                );
                let mut end = failed_session();
                if self.inputs.catalog.withdrawn() {
                    end.failure = Some(crate::realtime::withdrawn_failure());
                }
                self.end_openai_live(&attached, end).await?;
                Err(error)
            }
        }
    }

    /// The attach commit: records the session (when the create returned one),
    /// starts the call's usage clock and sends `started` on the watch.
    fn attach_openai_live(
        self: &Arc<Self>,
        record: &Record,
        session: Option<(String, OpenaiLiveAnswer)>,
    ) -> Result<Record, Refusal> {
        let calls = self.openai_live.lock().unwrap();
        let now = self.now();
        let attached = match self
            .store
            .attach_openai_live(&record.usage.record_id, session, now)
        {
            Ok(attached) => attached,
            Err(error) => {
                drop(calls);
                // The session can't be joined without its recorded id, so the
                // call ends; the end is best effort when storage is failing.
                let service = self.clone();
                let record = record.clone();
                self.spawn(async move {
                    let _ = service
                        .end_openai_live(&record, OpenaiLiveEnd::default())
                        .await;
                });
                return Err(if error.code == "storage_unavailable" {
                    error
                } else {
                    storage()
                });
            }
        };
        if let Some(live) = calls.get(&record.usage.record_id) {
            if let Some(hold) = live.hold.lock().unwrap().as_mut() {
                hold.admitted(now);
            }
            let call_id = attached.usage.call_id.clone().ok_or_else(storage)?;
            let _ = live
                .events
                .send(WatchEvent::new(WatchType::Started, call_id, now));
            // Routing learns that the admission's work started, as it does for
            // every other call and stream. The call's release stops the retries.
            let observations = Observations::new(&self.inputs);
            let record = attached.clone();
            let started = live.started.clone();
            self.spawn(async move { observations.start(&record, started).await });
        }
        Ok(attached)
    }

    /// Joins the server connection within [`JOIN_WINDOW`], then hands the
    /// call to the task that drives it and to its supervisor. From here on,
    /// that task owns the call's end.
    async fn join_openai_live(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn OpenaiLiveEngine>,
        session_id: &str,
        key_use: KeyUse<'_>,
    ) -> Result<(), JoinError> {
        let connection = self
            .connect_openai_live(record, engine, session_id, JOIN_WINDOW, key_use)
            .await?;
        let live = self
            .openai_live
            .lock()
            .unwrap()
            .get(&record.usage.record_id)
            .cloned();
        let Some(live) = live else {
            // The call ended while joining; close the session it no longer owns.
            close(connection.sender().as_ref(), record).await;
            return Err(Box::new((permanent("call_id_reuse"), None)));
        };
        let sender = connection.sender();
        *live.sender.lock().unwrap() = Some(sender.clone());
        let (outbox, inbox) = tokio::sync::mpsc::unbounded_channel();
        *live.outbox.lock().unwrap() = Some(outbox.clone());
        self.openai_live_ends
            .lock()
            .unwrap()
            .insert(record.usage.record_id.clone(), live.ending.clone());
        let driver = driver::Driver::new(
            self.clone(),
            live.clone(),
            engine.clone(),
            record.clone(),
            sender,
            outbox,
            inbox,
        );
        self.spawn(driver.run(connection));
        self.spawn(self.clone().supervise_openai_live(live, record.clone()));
        Ok(())
    }

    /// Opens the server connection, retrying with backoff within `window`.
    /// A late join (a rejoin, or recovery after a restart) reads the key with
    /// the record's stored admission credential even once its lease has
    /// passed, as a Gemini cancel does.
    pub(super) async fn connect_openai_live(
        &self,
        record: &Record,
        engine: &Arc<dyn OpenaiLiveEngine>,
        session_id: &str,
        window: Duration,
        key_use: KeyUse<'_>,
    ) -> Result<Box<dyn LiveConnection>, JoinError> {
        let url =
            join_url(&record.base_url, session_id).map_err(|_| Box::new((unavailable(), None)))?;
        let mut fault = None;
        let deadline = tokio::time::Instant::now() + window;
        let mut backoff = JOIN_FIRST_RETRY;
        loop {
            let attempt = async {
                let credential = self.live_credential(record, &url, key_use).await?;
                engine
                    .join(JoinRequest {
                        base_url: &record.base_url,
                        credential: &credential,
                        session_id,
                    })
                    .await
                    .map_err(|error| {
                        fault = error.fault();
                        unavailable()
                    })
            };
            match tokio::time::timeout_at(deadline, attempt).await {
                Ok(Ok(connection)) => return Ok(connection),
                // Another attempt would be refused the key again.
                Ok(Err(_))
                    if !matches!(key_use, KeyUse::Cleanup) && self.inputs.catalog.withdrawn() =>
                {
                    let refusal = tokens::availability(crate::catalog::WITHDRAWN_REASON);
                    return Err(Box::new((refusal, fault)));
                }
                Ok(Err(_)) if tokio::time::Instant::now() + backoff < deadline => {
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                }
                _ => return Err(Box::new((unavailable(), fault))),
            }
        }
    }

    /// Once the create has been sent, joining uses the lease rather than the
    /// time left for starting new work.
    async fn live_credential(
        &self,
        record: &Record,
        url: &str,
        key_use: KeyUse<'_>,
    ) -> Result<colliculus_engines::engine::EngineCredential, Refusal> {
        tokio::time::timeout(
            self.timeout(),
            self.credential(
                &record.usage.provider,
                &record.admission.account.credential_id,
                url,
                matches!(key_use, KeyUse::Send(_))
                    .then_some(record.admission.pin.lease_valid_until_ms),
                key_use,
            ),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()))
    }
}

/// The end of a call whose session may exist but couldn't be used.
fn failed_session() -> OpenaiLiveEnd {
    OpenaiLiveEnd {
        failure: Some(failure_of(unavailable())),
        incomplete: true,
        ..Default::default()
    }
}

/// Sends `session.close` once; its outcome is logged by code only.
pub(super) async fn close(sender: &dyn LiveSender, record: &Record) {
    let outcome = match sender
        .send(colliculus_engines::openai_live::Command::Close)
        .await
    {
        Ok(_) => "sent",
        Err(_) => "failed",
    };
    tracing::info!(
        call_id = record.usage.call_id.as_deref().unwrap_or_default(),
        outcome,
        "GPT-Live session close"
    );
}

async fn release_hold(hold: Option<LiveHold>) {
    if let Some(hold) = hold {
        hold.release().await;
    }
}
