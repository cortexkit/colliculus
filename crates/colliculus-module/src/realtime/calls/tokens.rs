use super::*;
use colliculus_core::{
    budget::{self, Attribution, LiveHold},
    jobs::{EngineBinding, PendingKey},
};
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_media::usage::{UsageCaller, UsageDevice};

pub(super) struct MintTarget {
    pub(super) binding: EngineBinding,
    pub(super) adapter: Arc<dyn RealtimeEngine>,
    pub(super) base: String,
    /// The trust period `base` was read in.
    pub(super) trust_id: Option<String>,
    pub(super) connect_url: String,
    pub(super) budget_cost: Option<u64>,
    pub(super) budget_attribution: Attribution,
}

impl Calls {
    pub async fn token(
        self: &Arc<Self>,
        principal: &str,
        request: TokenRequest,
        lane: &Lane,
    ) -> Result<TokenAnswer, Refusal> {
        self.token_from_route(
            principal,
            request,
            lane,
            None,
            Attribution::default(),
            crate::describe::EngineCatalog::from_engines(vec![])
                .facts
                .token_max_ttl_ms,
        )
        .await
    }

    pub(crate) async fn token_from_route(
        self: &Arc<Self>,
        principal: &str,
        request: TokenRequest,
        lane: &Lane,
        device: Option<UsageDevice>,
        budget_attribution: Attribution,
        token_max_ttl_ms: Option<u64>,
    ) -> Result<TokenAnswer, Refusal> {
        id(&request.call_id, "call_id")?;
        id(&request.agent_id, "agent_id")?;
        id(&request.decision_id, "decision_id")?;
        if self.routes_by_call(principal, &request)? {
            let input = claims::TokenInput {
                request,
                lane: lane.clone(),
                device,
                attribution: budget_attribution,
                ttl_ms: token_max_ttl_ms,
            };
            return self.claimed_token(principal, input).await;
        }
        self.issue_openai_token(principal, request, lane, device, budget_attribution)
            .await
    }

    pub(super) async fn issue_openai_token(
        self: &Arc<Self>,
        principal: &str,
        request: TokenRequest,
        lane: &Lane,
        device: Option<UsageDevice>,
        budget_attribution: Attribution,
    ) -> Result<TokenAnswer, Refusal> {
        self.available(principal, &request.call_id)?;
        self.check_purpose_model(&request)?;
        let declared = self
            .inputs
            .declared
            .read()
            .map_err(|_| unavailable())?
            .iter()
            .find(|binding| {
                binding.engine.kind == Kind::Realtime && binding.engine.model == request.model
            })
            .cloned();
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| {
                row.engine.kind == Kind::Realtime
                    && row.engine.model == request.model
                    && declared
                        .as_ref()
                        .is_none_or(|binding| row.engine.provider == binding.engine.provider)
            })
            .ok_or_else(|| unsupported("model"))?;
        let engine = &row.engine;
        let adapter = self.adapter(row)?;
        self.check_privacy(
            request.purpose,
            declared
                .as_ref()
                .map_or(engine.local, |binding| binding.engine.local),
        )?;
        let entry = self
            .inputs
            .catalog
            .record(&engine.provider, &engine.model)
            .map_err(|error| availability(error.reason()))?
            .ok_or_else(|| availability("no_catalog"))?;
        let trust_id = entry.trust_id;
        let CatalogValue::Entry(entry) = entry.value else {
            return Err(availability("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(availability("unpriced"));
        }
        let budget_cost = if request.purpose == RealtimePurpose::VoiceFront {
            let transcription = self
                .inputs
                .catalog
                .record(
                    &engine.provider,
                    row.transcription_model.as_deref().ok_or_else(storage)?,
                )
                .map_err(|error| availability(error.reason()))?
                .ok_or_else(|| availability("no_catalog"))?;
            let CatalogValue::Entry(transcription) = transcription.value else {
                return Err(availability("no_catalog"));
            };
            if !transcription.is_priced("rate.input_audio.per_second") {
                return Err(availability("unpriced"));
            }
            crate::budget::voice_minute(&entry, &transcription)
        } else {
            crate::budget::dictation_minute(&entry)
        };
        let binding = declared.ok_or_else(|| availability("credential_unavailable"))?;
        let base = entry.wire_api.ok_or_else(|| availability("no_catalog"))?;
        // Clients need a usable vendor URL; fail before spending an admission or minting.
        let connect_url =
            connect_url(&base).ok_or_else(|| availability("connect_url_unavailable"))?;
        let target = MintTarget {
            binding,
            adapter,
            base,
            trust_id,
            connect_url,
            budget_cost,
            budget_attribution,
        };
        let (send, receive) = oneshot::channel();
        let service = self.clone();
        let principal = principal.to_owned();
        let lane = lane.clone();
        self.spawn(async move {
            let result = service
                .issue(principal, request, target, lane, device)
                .await;
            let _ = send.send(result);
        });
        receive.await.map_err(|_| unavailable())?
    }

    pub(super) async fn issue(
        self: &Arc<Self>,
        principal: String,
        request: TokenRequest,
        target: MintTarget,
        lane: Lane,
        device: Option<UsageDevice>,
    ) -> Result<TokenAnswer, Refusal> {
        let budget_hold = self
            .reserve_token_budget(
                &principal,
                &request,
                target.binding.engine.local,
                &target.budget_attribution,
                target.budget_cost,
            )
            .await?;
        let (fork, session) = if request.purpose == RealtimePurpose::VoiceFront {
            let (fork, session) = self
                .prepare_front(&principal, &request, &target.binding.engine.model)
                .await?;
            (Some(fork), session)
        } else {
            (None, SessionConfig::Dictation)
        };
        let result = async {
            let permit = lane.acquire()?;
            self.mint(
                principal,
                request,
                target,
                permit,
                session,
                fork.clone(),
                device,
                budget_hold,
            )
            .await
        }
        .await;
        if result.is_err() {
            self.end_fork(fork).await;
        }
        result
    }

    // Reserve only after catalog eligibility has been checked and before any fork or admission.
    pub(super) async fn reserve_gemini_budget(
        &self,
        principal: &str,
        model: LiveModel,
        request: &TokenRequest,
        attribution: &Attribution,
        entry: &crate::catalog::CatalogEntry,
    ) -> Result<Option<LiveHold>, Refusal> {
        self.reserve_token_budget(
            principal,
            request,
            false,
            attribution,
            match model {
                LiveModel::Live1 => crate::budget::live_minute(entry),
                LiveModel::Duplex1 => crate::budget::duplex_minute(entry),
            },
        )
        .await
    }

    pub(super) async fn reserve_token_budget(
        &self,
        principal: &str,
        request: &TokenRequest,
        local: bool,
        attribution: &Attribution,
        cost: Option<u64>,
    ) -> Result<Option<LiveHold>, Refusal> {
        Ok(if !local && self.budget.enabled() {
            // Two overlapping mints must not both consume one card approval.
            let _gate = self.token_budget_gate.lock().await;
            let key = PendingKey::new(
                "realtime.token",
                principal,
                &request.call_id,
                request,
                attribution,
            )?;
            let check = attribution.request(
                budget::mint_request_id(),
                cost,
                Some(request.decision_id.clone()),
            );
            Some(
                key.start_live(
                    &self.inputs.store,
                    self.inputs.clock.as_ref(),
                    &self.budget,
                    check,
                )
                .await?,
            )
        } else {
            None
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn mint(
        self: &Arc<Self>,
        principal: String,
        request: TokenRequest,
        target: MintTarget,
        permit: Permit,
        session: SessionConfig,
        fork: Option<front::Fork>,
        device: Option<UsageDevice>,
        budget_hold: Option<LiveHold>,
    ) -> Result<TokenAnswer, Refusal> {
        let MintTarget {
            binding,
            adapter,
            base,
            trust_id,
            connect_url,
            ..
        } = target;
        let engine = binding.engine;
        let conversation = format!(
            "call:{:x}",
            Sha256::digest(
                serde_json::to_vec(
                    &serde_json::json!({"principal":principal,"call_id":request.call_id})
                )
                .map_err(|_| storage())?
            )
        );
        let admission_request = AccountForRequest::new(
            &binding.account_provider,
            &engine.model,
            &conversation,
            format!("{conversation}/t/{}", uuid::Uuid::new_v4().simple()),
        )
        .with_decision_id(&request.decision_id)
        .with_hold_wait_max_s(0);
        let admission = tokio::time::timeout(
            self.timeout(),
            self.inputs.routing.account_for(admission_request.clone()),
        )
        .await
        .map_err(|_| unavailable())??;
        let issue = self.now();
        // All attaches share one monotonic bound, including time spent minting and queued.
        let deadline = tokio::time::Instant::now()
            + Duration::from_millis(admission.pin.admission_valid_until_ms.saturating_sub(issue));
        let mut pending_failure = None;
        let mint = async {
            let url = colliculus_engines::openai::realtime::mint_url(&base)
                .map_err(|error| refusal(outcome::failure(&error)))?;
            let credential = self
                .credential(
                    &engine.provider,
                    &admission.account.credential_id,
                    &url,
                    Some(admission.pin.admission_valid_until_ms),
                    KeyUse::Send(trust_id.as_deref()),
                )
                .await
                .inspect_err(|error| {
                    credential_refusal(
                        "realtime.token",
                        &principal,
                        &request,
                        &engine.provider,
                        &admission.account.credential_id,
                        error,
                    )
                })?;
            // No await separates the final validity check from starting the vendor request.
            let now = self.now();
            if now >= admission.pin.admission_valid_until_ms {
                return Err(crate::realtime::admission_lapsed());
            }
            // Keep an irrevocable vendor secret as close to the admission as possible,
            // with OpenAI's 10 s minimum. The reference expiry below still caps attach
            // at admission validity even when the vendor's minimum outlives it.
            let remaining_s = (admission.pin.admission_valid_until_ms - now) / 1000;
            adapter
                .mint(MintRequest {
                    base_url: base.clone(),
                    credential,
                    session,
                    expires_after_s: remaining_s.clamp(10, 60),
                })
                .await
                .map_err(|error| {
                    pending_failure =
                        outcome::account_failure(&error, &admission.admission.id, self.now());
                    let error = refusal(outcome::failure(&error));
                    credential_refusal(
                        "realtime.token",
                        &principal,
                        &request,
                        &engine.provider,
                        &admission.account.credential_id,
                        &error,
                    );
                    error
                })
        };
        let minted = match tokio::time::timeout(self.timeout(), mint)
            .await
            .unwrap_or_else(|_| Err(unavailable()))
        {
            Ok(minted) => minted,
            Err(error) => {
                drop(permit);
                if let Some(failure) = pending_failure {
                    super::super::observations::Observations::new(&self.inputs)
                        .release_failed_setup(&admission, &failure)
                        .await;
                } else {
                    self.release(&admission).await;
                }
                return Err(error);
            }
        };
        let expires_at_ms = issue
            .saturating_add(60000)
            .min(admission.pin.admission_valid_until_ms)
            .min(minted.expires_at.saturating_mul(1000));
        if self.now() >= expires_at_ms {
            drop(permit);
            self.release(&admission).await;
            return Err(crate::realtime::admission_lapsed());
        }
        let reference = Reference {
            nonce: uuid::Uuid::new_v4().to_string(),
            principal,
            request,
            provider: engine.provider.clone(),
            expires_at_ms,
            fingerprint: format!("{:x}", Sha256::digest(minted.secret.expose().as_bytes())),
            admission: admission.clone(),
            fork_id: fork.as_ref().map(|fork| fork.id.clone()),
            interaction_id: None,
        };
        let token_ref = match reference.encode(&self.key) {
            Ok(reference) => reference,
            Err(error) => {
                drop(permit);
                self.release(&admission).await;
                return Err(error);
            }
        };
        // A key that is never used leaves nothing on disk, so this line is the
        // only trace that one was issued when a phone's call later fails to start.
        tracing::info!(
            call_id = reference.request.call_id,
            agent_id = reference.request.agent_id,
            purpose = ?reference.request.purpose,
            model = reference.request.model,
            decision_id = reference.request.decision_id,
            expires_in_ms = expires_at_ms.saturating_sub(self.now()),
            "realtime key issued"
        );
        let answer = TokenAnswer::new(
            minted.secret.expose().into(),
            token_ref.clone(),
            expires_at_ms,
            binding.account_provider,
            engine.model,
        )
        .with_connect_url(connect_url);
        let token = Arc::new(Token {
            trust_id,
            caller: UsageCaller::new(Some(reference.request.agent_id.clone()), device),
            reference,
            session: minted.session_id,
            base,
            admission,
            request: admission_request,
            deadline,
            engine: adapter,
            turn: tokio::sync::Mutex::new(()),
            state: Mutex::new(TokenState {
                permit: Some(permit.into_token(expires_at_ms)?),
                attaches: 0,
                spent: false,
                fork,
                budget_hold,
            }),
            changed: Notify::new(),
        });
        self.tokens
            .lock()
            .unwrap()
            .insert(token_ref.clone(), token.clone());
        let service = self.clone();
        self.spawn(async move {
            loop {
                let changed = token.changed.notified();
                let done = {
                    let mut state = token.state.lock().unwrap();
                    if service.now() >= expires_at_ms && state.attaches == 0 {
                        let expired = !state.spent;
                        state.spent = true;
                        state.permit.take();
                        Some(expired)
                    } else { None }
                };
                if done.is_some() { break; }
                tokio::select! { _ = changed => {}, _ = tokio::time::sleep(Duration::from_millis(expires_at_ms.saturating_sub(service.now()).clamp(1, 1000))) => {} }
            }
            let (fork, hold) = {
                let mut state = token.state.lock().unwrap();
                (state.fork.take(), state.budget_hold.take())
            };
            if let Some(hold) = hold {
                hold.release().await;
            }
            service.end_fork(fork).await;
            // Media 0.1.8 CONTRACT.md:463: unattached admissions lapse at routing
            // without renewals or terminal observations; only the lane slot is freed.
            service.tokens.lock().unwrap().remove(&token_ref);
        });
        Ok(answer)
    }

    pub async fn started(
        self: &Arc<Self>,
        principal: &str,
        request: CallStartedRequest,
    ) -> Result<CallStartedAnswer, Refusal> {
        id(&request.call_id, "call_id")?;
        id(&request.vendor_session_id, "vendor_session_id")?;
        if let Some(record) = self.store.gemini_binding(principal, &request.call_id)? {
            return self.gemini_started(record, request).await;
        }
        // On `openai_live` Voice and Media attaches the call itself when its
        // vendor create succeeds, so the phone never sends call_started.
        if self
            .store
            .openai_live_binding(principal, &request.call_id)?
            .is_some()
        {
            return Err(permanent("token_call_mismatch"));
        }
        if let Some(answer) = self.replay(principal, &request)? {
            return Ok(answer);
        }
        let reference = Reference::decode(&request.token_ref, &self.key)?;
        if reference.principal != principal
            || reference.request.call_id != request.call_id
            || self.now() >= reference.expires_at_ms
        {
            return Err(permanent("token_call_mismatch"));
        }
        let token = self
            .tokens
            .lock()
            .unwrap()
            .get(&request.token_ref)
            .cloned()
            .ok_or_else(|| permanent("vendor_call_mismatch"))?;
        {
            let mut state = token.state.lock().unwrap();
            if state.spent {
                return Err(permanent("token_call_mismatch"));
            }
            state
                .permit
                .as_ref()
                .ok_or_else(|| permanent("token_call_mismatch"))?
                .begin_attach()?;
            state.attaches += 1;
        }
        let service = self.clone();
        let principal = principal.to_owned();
        let (send, receive) = oneshot::channel();
        self.spawn(async move {
            let result = service.attach(&principal, &request, &token).await;
            {
                let mut state = token.state.lock().unwrap();
                state.attaches -= 1;
                if let Some(permit) = &state.permit {
                    permit.finish_unconfirmed_attach();
                }
            }
            token.changed.notify_one();
            let _ = send.send(result);
        });
        receive.await.map_err(|_| unavailable())?
    }

    async fn attach(
        self: &Arc<Self>,
        principal: &str,
        request: &CallStartedRequest,
        token: &Arc<Token>,
    ) -> Result<CallStartedAnswer, Refusal> {
        let until = token.admission.pin.admission_valid_until_ms;
        let deadline = token.deadline.min(
            tokio::time::Instant::now() + Duration::from_millis(until.saturating_sub(self.now())),
        );
        let _turn = tokio::time::timeout_at(deadline, token.turn.lock())
            .await
            .map_err(|_| permanent("vendor_call_mismatch"))?;
        if let Some(answer) = self.replay(principal, request)? {
            return Ok(answer);
        }
        if token.state.lock().unwrap().spent {
            return Err(permanent("token_call_mismatch"));
        }
        if self.now() >= until || tokio::time::Instant::now() >= deadline {
            return Err(permanent("vendor_call_mismatch"));
        }
        let check = async {
            let url = colliculus_engines::openai::realtime::attach_url(
                &token.base,
                &request.vendor_session_id,
            )
            .map_err(|error| refusal(outcome::failure(&error)))?;
            let credential = self
                .credential(
                    &token.reference.provider,
                    &token.admission.account.credential_id,
                    &url,
                    Some(until),
                    KeyUse::Send(token.trust_id.as_deref()),
                )
                .await
                .inspect_err(|error| {
                    credential_refusal(
                        "realtime.call_started",
                        principal,
                        &token.reference.request,
                        &token.reference.provider,
                        &token.admission.account.credential_id,
                        error,
                    )
                })?;
            if self.now() >= until || tokio::time::Instant::now() >= deadline {
                return Err(permanent("vendor_call_mismatch"));
            }
            token
                .engine
                .attach(AttachRequest {
                    base_url: token.base.clone(),
                    credential,
                    call_id: request.vendor_session_id.clone(),
                    expected_session_id: token.session.clone(),
                    purpose: token.reference.request.purpose,
                })
                .await
                .map_err(|_| permanent("vendor_call_mismatch"))
        };
        // The admission bounds credentials, handshake, update write and binding acknowledgement.
        // An unconfirmed socket is dropped, never hung up: its call may belong to someone else.
        // The phone closes its WebRTC call if call_started is refused or unanswered for five seconds.
        let checked = tokio::time::timeout_at(deadline, check).await;
        if self.now() >= until || tokio::time::Instant::now() >= deadline {
            return Err(permanent("vendor_call_mismatch"));
        }
        let session = checked.map_err(|_| permanent("vendor_call_mismatch"))??;
        let now = self.now();
        tracing::info!(
            call_id = request.call_id,
            agent_id = token.reference.request.agent_id,
            purpose = ?token.reference.request.purpose,
            model = token.reference.request.model,
            "realtime call attached"
        );
        let answer =
            CallStartedAnswer::new(request.call_id.clone(), request.vendor_session_id.clone());
        let mut usage = UsageRecord::new(
            colliculus_core::realtime::call_record_id(
                principal,
                &request.call_id,
                &token.reference.provider,
                &token.reference.request.model,
            ),
            principal.into(),
            token.reference.provider.clone(),
            token.reference.request.model.clone(),
            ChargeBasis::Vendor,
            UsageStatus::Ended,
        )
        .with_call_id(request.call_id.clone())
        .with_decision_id(token.reference.request.decision_id.clone())
        .with_caller(token.caller.clone())
        .with_credential_ref(token.admission.account.credential_id.clone())
        .with_times(now, now);
        let forks = {
            let state = token.state.lock().unwrap();
            usage.budget_request_id = state
                .budget_hold
                .as_ref()
                .and_then(LiveHold::usage_id)
                .map(str::to_owned);
            state.fork.iter().map(front::Fork::record).collect()
        };
        let written = self.store.attach_call_with_forks(
            usage,
            token.admission.clone(),
            token.base.clone(),
            CallBinding {
                request: request.clone(),
                answer: answer.clone(),
                vendor_session_id: token.session.clone(),
            },
            forks,
            (token.reference.request.purpose == RealtimePurpose::VoiceFront)
                .then(|| {
                    self.inputs
                        .rows
                        .iter()
                        .find(|row| {
                            row.engine.kind == Kind::Realtime
                                && row.engine.model == token.reference.request.model
                        })
                        .and_then(|row| row.transcription_model.clone())
                })
                .flatten(),
        );
        let permit = {
            let mut state = token.state.lock().unwrap();
            state.spent = true;
            state.permit.take().unwrap()
        };
        match written {
            Ok(record) => {
                let (fork, mut budget_hold) = {
                    let mut state = token.state.lock().unwrap();
                    (state.fork.take(), state.budget_hold.take())
                };
                if let Some(hold) = &mut budget_hold {
                    hold.admitted(&token.admission.account.credential_id, now);
                }
                let permit = permit.into_call()?;
                self.start_call(
                    record,
                    token.request.clone(),
                    session,
                    permit,
                    fork,
                    budget_hold,
                );
                Ok(answer)
            }
            Err(error) => {
                drop(session);
                drop(permit);
                drop(_turn);
                let service = self.clone();
                let cleanup = token.clone();
                let vendor = request.vendor_session_id.clone();
                let fork = token.state.lock().unwrap().fork.take();
                self.spawn(async move {
                    service.end_fork(fork).await;
                });
                let service = self.clone();
                self.spawn(async move {
                    service
                        .hangup_at(
                            &cleanup.base,
                            &cleanup.reference.provider,
                            &cleanup.admission.account.credential_id,
                            &vendor,
                            cleanup.engine.clone(),
                        )
                        .await;
                });
                self.release(&token.admission).await;
                Err(error)
            }
        }
    }
}

fn credential_refusal(
    operation: &str,
    principal: &str,
    request: &TokenRequest,
    provider: &str,
    credential_id: &str,
    refusal: &Refusal,
) {
    let mut log = crate::logging::RequestLog::new(
        operation,
        principal,
        &serde_json::json!({
            "call_id": request.call_id, "agent_id": request.agent_id,
            "decision_id": request.decision_id, "model": request.model,
            "provider": provider, "purpose": request.purpose, "kind": "realtime",
        }),
    );
    log.credential_id = credential_id.into();
    log.engine_kind = "realtime".into();
    log.refusal(refusal);
}

fn connect_url(base: &str) -> Option<String> {
    let mut url = reqwest::Url::parse(base).ok()?;
    if url.scheme() != "https" || url.host_str().is_none() {
        return None;
    }
    url.set_path(&format!(
        "{}/realtime/calls",
        url.path().trim_end_matches('/')
    ));
    let url = String::from(url);
    (url.len() <= 2048).then_some(url)
}

pub(super) fn availability(reason: &str) -> Refusal {
    crate::catalog::unavailable(reason)
}

#[cfg(test)]
mod tests {
    use super::connect_url;

    #[test]
    fn connect_url_omits_non_https_hostless_and_malformed_bases() {
        for base in [
            "http://127.0.0.1/v1",
            "wss://example.invalid/v1",
            "file:///v1",
            "https://",
            "https://?query",
            "not a URL",
        ] {
            assert_eq!(connect_url(base), None, "base: {base}");
        }
    }
}
