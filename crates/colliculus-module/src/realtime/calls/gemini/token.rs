use super::super::*;
use super::front::LiveFront;
use colliculus_core::{
    budget::{Attribution, LiveHold},
    realtime::{call_record_id, GeminiBinding, GeminiPass, GeminiPendingEnd, GeminiSetup},
};
use colliculus_engines::{
    gemini_live::{
        CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, PassLifetime, MODEL,
    },
    rows::Family,
};
use cortexkit_role_media::usage::{UsageCaller, UsageDevice};

type CallKey = (String, String);
type Turn = Arc<tokio::sync::Mutex<()>>;

#[derive(Default)]
pub(in crate::realtime::calls) struct Claims(Mutex<HashMap<CallKey, Turn>>);

pub(super) struct Claim {
    service: Arc<Calls>,
    key: CallKey,
    turn: Turn,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Claim {
    pub(super) async fn wait(&mut self) {
        if self.guard.is_none() {
            self.guard = Some(self.turn.clone().lock_owned().await);
        }
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        drop(self.guard.take());
        let mut claims = self.service.gemini_claims.0.lock().unwrap();
        // The map and this claim are the only owners once the last waiter leaves.
        if Arc::strong_count(&self.turn) == 2 {
            claims.remove(&self.key);
        }
    }
}

pub(in crate::realtime::calls) struct PendingResources {
    pub(super) permit: Option<Permit>,
    // Extension still needs the live hold's request, but release belongs to the record.
    pub(super) hold: Option<LiveHold>,
    pub(super) fork: front::Fork,
}

struct TokenInput {
    request: TokenRequest,
    lane: Lane,
    device: Option<UsageDevice>,
    attribution: Attribution,
    ttl_ms: Option<u64>,
}

impl Calls {
    pub(super) fn gemini_claim(self: &Arc<Self>, principal: &str, call_id: &str) -> Claim {
        let key = (principal.to_owned(), call_id.to_owned());
        let mut claims = self.gemini_claims.0.lock().unwrap();
        let turn = claims.entry(key.clone()).or_default().clone();
        let guard = turn.clone().try_lock_owned().ok();
        Claim {
            service: self.clone(),
            key,
            turn,
            guard,
        }
    }

    pub(crate) fn uses_gemini(
        &self,
        principal: &str,
        request: &TokenRequest,
    ) -> Result<bool, Refusal> {
        Ok(request.model == MODEL
            || self
                .gemini_claims
                .0
                .lock()
                .unwrap()
                .contains_key(&(principal.into(), request.call_id.clone()))
            || self
                .store
                .gemini_binding(principal, &request.call_id)?
                .is_some())
    }

    pub(in crate::realtime::calls) async fn gemini_token(
        self: &Arc<Self>,
        principal: &str,
        request: TokenRequest,
        lane: &Lane,
        device: Option<UsageDevice>,
        attribution: Attribution,
        ttl_ms: Option<u64>,
    ) -> Result<TokenAnswer, Refusal> {
        let mut claim = self.gemini_claim(principal, &request.call_id);
        let input = TokenInput {
            request,
            lane: lane.clone(),
            device,
            attribution,
            ttl_ms,
        };
        let (send, receive) = oneshot::channel();
        // A dropped request must not abandon an admission or an in-flight create.
        self.spawn(async move {
            claim.wait().await;
            let _ = send.send(claim.service.issue_gemini(&claim.key.0, input).await);
        });
        receive.await.map_err(|_| unavailable())?
    }

    async fn issue_gemini(
        self: &Arc<Self>,
        principal: &str,
        input: TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let request = &input.request;
        let offers_gemini = request.offers_protocol(&CallProtocol::GeminiLive);
        if request.model == MODEL && !offers_gemini {
            return Err(protocol_unsupported(&request.model));
        }
        let known = self.store.gemini_binding(principal, &request.call_id)?;
        if known.is_none() && request.model != MODEL {
            // A claimant can refuse before reserving a binding. Only then may a
            // request for another protocol proceed without a Gemini binding.
            return self
                .issue_openai_token(
                    principal,
                    input.request,
                    &input.lane,
                    input.device,
                    input.attribution,
                )
                .await;
        }
        if !offers_gemini {
            return Err(protocol_unsupported(&request.model));
        }
        let ttl_ms = input.ttl_ms.ok_or_else(storage)?;
        let (record, engine) = if let Some(record) = known {
            let binding = binding(&record)?;
            for (matches, field) in [
                (request.model == record.usage.model, "model"),
                (request.agent_id == binding.agent_id, "agent_id"),
                (request.purpose == binding.purpose, "purpose"),
            ] {
                if !matches {
                    return Err(super::super::super::audio::invalid(field));
                }
            }
            gemini_bound(&record)?;
            let engine = self.gemini_engine()?;
            let record = if binding.attached.is_some() {
                self.renew_gemini_admission(&record).await?
            } else {
                self.check_gemini_pending(&record, &engine)?;
                record
            };
            (record, engine)
        } else {
            self.available(principal, &request.call_id)?;
            self.check_purpose_model(request)?;
            if request.purpose != RealtimePurpose::VoiceFront {
                return Err(unsupported("model"));
            }
            let engine = self.gemini_engine()?;
            let (record, front) = self.begin_gemini_token(principal, &input).await?;
            self.watch_gemini_pending(&record, engine.clone());
            (
                self.create_gemini_interaction(&record, &engine, &front)
                    .await?,
                engine,
            )
        };
        self.mint_gemini_pass(&record, &engine, request, ttl_ms)
            .await
    }

    pub(super) fn gemini_engine(&self) -> Result<Arc<dyn GeminiLiveEngine>, Refusal> {
        #[cfg(all(test, feature = "test-fakes"))]
        if let Some(engine) = self.gemini_adapter.lock().unwrap().clone() {
            return Ok(engine);
        }
        self.inputs
            .rows
            .iter()
            .find(|row| row.family == Family::GeminiLive && row.engine.model == MODEL)
            .and_then(|row| {
                #[cfg(feature = "test-fakes")]
                if let Some(engine) = self.gemini_injected.get(&row.key()) {
                    return Some(engine.clone());
                }
                row.gemini_live_adapter(self.timeout())
            })
            .ok_or_else(|| unsupported("model"))
    }

    async fn begin_gemini_token(
        &self,
        principal: &str,
        input: &TokenInput,
    ) -> Result<(Record, LiveFront), Refusal> {
        let request = &input.request;
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| row.family == Family::GeminiLive && row.engine.model == MODEL)
            .ok_or_else(|| unsupported("model"))?;
        let provider = &row.engine.provider;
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
            .record(provider, MODEL)
            .map_err(|_| tokens::availability("catalog_unavailable"))?
            .ok_or_else(|| tokens::availability("no_catalog"))?;
        let CatalogValue::Entry(entry) = entry.value else {
            return Err(tokens::availability("no_catalog"));
        };
        if row.rate_keys.iter().any(|key| !entry.is_priced(key)) {
            return Err(tokens::availability("unpriced"));
        }
        let declared = declared.ok_or_else(|| tokens::availability("credential_unavailable"))?;
        let base = entry
            .wire_api
            .clone()
            .ok_or_else(|| tokens::availability("no_catalog"))?;
        let mut hold = self
            .reserve_gemini_budget(principal, request, &input.attribution, &entry)
            .await?;
        let fork = match self.prepare_fork(&request.agent_id).await {
            Ok(fork) => fork,
            Err(error) => {
                release_hold(hold).await;
                return Err(error);
            }
        };
        let result = async {
            let front = tokio::time::timeout(
                self.timeout(),
                self.gemini_front_pack(principal, &request.agent_id, &request.call_id),
            )
            .await
            .map_err(|_| unavailable())??;
            let permit = input.lane.acquire()?;
            let record_id = call_record_id(principal, &request.call_id, provider, MODEL);
            let route = AccountForRequest::new(
                declared.account_provider,
                MODEL,
                &record_id,
                format!("{record_id}/t/{}", uuid::Uuid::new_v4().simple()),
            )
            .with_decision_id(&request.decision_id)
            .with_hold_wait_max_s(0);
            let admission =
                tokio::time::timeout(self.timeout(), self.inputs.routing.account_for(route))
                    .await
                    .map_err(|_| unavailable())??;
            let now = self.now();
            let mut usage = UsageRecord::new(
                record_id,
                principal.into(),
                provider.clone(),
                MODEL.into(),
                ChargeBasis::Vendor,
                UsageStatus::Ended,
            )
            .with_call_id(request.call_id.clone())
            .with_decision_id(request.decision_id.clone())
            .with_caller(UsageCaller::new(
                Some(request.agent_id.clone()),
                input.device.clone(),
            ))
            .with_credential_ref(admission.account.credential_id.clone())
            .with_times(now, now);
            usage.budget_request_id = hold
                .as_ref()
                .and_then(LiveHold::usage_id)
                .map(str::to_owned);
            let hold_id = hold.as_mut().and_then(LiveHold::take_hold_id);
            let setup = GeminiSetup {
                agent_id: request.agent_id.clone(),
                purpose: request.purpose,
                fork: fork.record(),
                hold_id: hold_id.clone(),
            };
            let written = {
                let mut pending = self.gemini_pending.lock().unwrap();
                self.store
                    .begin_gemini(usage, admission.clone(), base, setup)
                    .map(|record| {
                        pending.insert(
                            record.usage.record_id.clone(),
                            PendingResources {
                                permit: Some(permit),
                                hold: hold.take(),
                                fork: fork.clone(),
                            },
                        );
                        (record, front)
                    })
            };
            match written {
                Ok(record) => Ok(record),
                Err(error) => {
                    self.release(&admission).await;
                    if let Some(hold_id) = hold_id {
                        let _ = self.budget.release(&hold_id).await;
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

    async fn create_gemini_interaction(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
        front: &LiveFront,
    ) -> Result<Record, Refusal> {
        let credential = match self.gemini_spend_credential(record, engine).await {
            Ok(credential) => credential,
            Err(error) => {
                return self.fail_gemini_setup(
                    record,
                    engine,
                    GeminiPendingEnd::CreateRefused,
                    None,
                    error,
                );
            }
        };
        let id = match engine
            .create(CreateRequest {
                base_url: &record.base_url,
                credential: &credential,
                voice: &front.voice,
                system_instruction: &front.system_instruction,
                silent_seed: &front.silent_seed,
                tools: &front.tools,
            })
            .await
        {
            Ok(id) => id,
            Err(error) => {
                let (reason, error) = match error {
                    CreateError::Refused(error) => (GeminiPendingEnd::CreateRefused, error),
                    CreateError::Unknown(error) => (GeminiPendingEnd::CreateUnknown, error),
                };
                return self.fail_gemini_setup(
                    record,
                    engine,
                    reason,
                    outcome::account_failure(&error, &record.admission.admission.id, self.now()),
                    refusal(outcome::failure(&error)),
                );
            }
        };
        let updated =
            self.store
                .record_gemini_interaction(&record.usage.record_id, id, self.now())?;
        if updated.terminal {
            self.spawn_gemini_cancel(&updated, engine.clone());
        }
        self.check_gemini_pending(&updated, engine)?;
        Ok(updated)
    }

    async fn mint_gemini_pass(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
        request: &TokenRequest,
        ttl_ms: u64,
    ) -> Result<TokenAnswer, Refusal> {
        let interaction_id = binding(record)?
            .interaction_id
            .as_deref()
            .ok_or_else(storage)?;
        let credential = self.gemini_spend_credential(record, engine).await?;
        let issued_at_ms = self.now();
        let bound_ms = self.check_gemini_spend_bound(record, engine)?;
        if ttl_ms == 0 {
            return Err(crate::realtime::admission_lapsed());
        }
        let minted = match engine
            .mint(
                InteractionRequest {
                    base_url: &record.base_url,
                    credential: &credential,
                    interaction_id,
                },
                PassLifetime {
                    issued_at_ms,
                    token_max_ttl_ms: ttl_ms,
                    bound_ms,
                },
            )
            .await
        {
            Ok(minted) => minted,
            Err(error) => {
                let mapped = refusal(outcome::failure(&error));
                let evidence =
                    outcome::account_failure(&error, &record.admission.admission.id, self.now());
                if binding(record)?.attached.is_some() {
                    self.check_gemini_spend_bound(record, engine)?;
                    if let Some(evidence) = evidence {
                        self.store.record_gemini_mint_failure(
                            &record.usage.record_id,
                            evidence,
                            self.now(),
                        )?;
                    }
                } else {
                    if let Some(evidence) =
                        evidence.filter(|evidence| evidence.kind == ObserveKind::CredentialRefused)
                    {
                        return self.fail_gemini_setup(
                            record,
                            engine,
                            GeminiPendingEnd::MintRefused,
                            Some(evidence),
                            mapped,
                        );
                    }
                    self.check_gemini_pending(record, engine)?;
                }
                return Err(mapped);
            }
        };
        // A pass minted after the binding ends must not reach the phone.
        // If it is still connectable, record its revoke duty before attempting the revoke.
        let written = self.persist_gemini_pass(&record.usage.record_id, &minted);
        if written.as_ref().map_or(true, |r| r.terminal) {
            let pass = GeminiPass::new(minted.revoke_id.expose(), minted.vendor_expires_at_ms)
                .ok_or_else(storage)?;
            self.revoke_gemini_pass(record, interaction_id, engine.as_ref(), &pass)
                .await;
        }
        self.check_gemini_spend_bound(&written?, engine)?;
        let expires_at_ms = minted.expires_at_ms;
        if self.now() >= expires_at_ms {
            return Err(unavailable());
        }
        let mut request = request.clone();
        request.decision_id = record.usage.decision_id.clone().ok_or_else(storage)?;
        let reference = Reference {
            nonce: uuid::Uuid::new_v4().to_string(),
            principal: record.usage.principal.clone(),
            request,
            provider: record.usage.provider.clone(),
            expires_at_ms,
            fingerprint: format!("{:x}", Sha256::digest(minted.pass.expose().as_bytes())),
            admission: record.admission.clone(),
            fork_id: record.forks.first().map(|fork| fork.fork_id.clone()),
            interaction_id: Some(interaction_id.into()),
        };
        let token_ref = reference.encode(&self.key)?;
        Ok(TokenAnswer::new(
            minted.pass.expose().into(),
            token_ref,
            expires_at_ms,
            record.admission.account.provider.clone(),
            record.usage.model.clone(),
        )
        .with_connect_url(minted.connect_url.expose().into())
        .with_protocol(CallProtocol::GeminiLive)
        .with_interaction_id(interaction_id.into()))
    }

    async fn gemini_spend_credential(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
    ) -> Result<EngineCredential, Refusal> {
        let bound = self.check_gemini_spend_bound(record, engine)?;
        let credential = tokio::time::timeout(
            self.timeout(),
            self.credential(
                &record.usage.provider,
                &record.admission.account.credential_id,
                &record.base_url,
                Some(bound),
            ),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()));
        self.check_gemini_spend_bound(record, engine)?;
        credential
    }

    fn check_gemini_spend_bound(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
    ) -> Result<u64, Refusal> {
        if binding(record)?.attached.is_none() {
            return self.check_gemini_pending(record, engine);
        }
        let bound = gemini_bound(&self.current_gemini(record)?)?;
        if self.now() >= bound {
            return Err(unavailable());
        }
        Ok(bound)
    }

    fn check_gemini_pending(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
    ) -> Result<u64, Refusal> {
        let mut pending = self.gemini_pending.lock().unwrap();
        let current = self.current_gemini(record)?;
        let bound = pending_bound(&current)?;
        if self.now() >= bound {
            self.finish_gemini_setup(
                &current,
                &mut pending,
                engine,
                GeminiPendingEnd::AdmissionLapsed,
                None,
            )?;
            return Err(crate::realtime::admission_lapsed());
        }
        Ok(bound)
    }

    fn fail_gemini_setup<T>(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
        reason: GeminiPendingEnd,
        evidence: Option<AccountObserveRequest>,
        error: Refusal,
    ) -> Result<T, Refusal> {
        let mut pending = self.gemini_pending.lock().unwrap();
        let current = self.current_gemini(record)?;
        let bound = pending_bound(&current)?;
        if self.now() >= bound {
            self.finish_gemini_setup(
                &current,
                &mut pending,
                engine,
                GeminiPendingEnd::AdmissionLapsed,
                evidence,
            )?;
            Err(crate::realtime::admission_lapsed())
        } else {
            self.finish_gemini_setup(&current, &mut pending, engine, reason, evidence)?;
            Err(error)
        }
    }

    pub(super) fn current_gemini(&self, record: &Record) -> Result<Record, Refusal> {
        self.store
            .gemini_binding(
                &record.usage.principal,
                record.usage.call_id.as_deref().ok_or_else(storage)?,
            )?
            .ok_or_else(storage)
    }

    fn finish_gemini_setup(
        self: &Arc<Self>,
        record: &Record,
        pending: &mut HashMap<String, PendingResources>,
        engine: &Arc<dyn GeminiLiveEngine>,
        reason: GeminiPendingEnd,
        evidence: Option<AccountObserveRequest>,
    ) -> Result<(), Refusal> {
        let id = &record.usage.record_id;
        let permit = pending.get_mut(id).map(|p| &mut p.permit);
        self.end_gemini_pending(
            id,
            reason,
            evidence,
            permit.unwrap_or(&mut None),
            Some(engine.clone()),
        )?;
        pending.remove(id);
        Ok(())
    }

    fn watch_gemini_pending(self: &Arc<Self>, record: &Record, engine: Arc<dyn GeminiLiveEngine>) {
        let record = record.clone();
        let service = self.clone();
        self.spawn(async move {
            let bound = record.admission.pin.admission_valid_until_ms;
            loop {
                if !service
                    .gemini_pending
                    .lock()
                    .unwrap()
                    .contains_key(&record.usage.record_id)
                {
                    return;
                }
                let wait = bound.saturating_sub(service.now());
                if wait == 0 {
                    match service.check_gemini_pending(&record, &engine) {
                        Ok(_) => {}
                        Err(error) if error.code == "storage_unavailable" => {}
                        Err(_) => return,
                    }
                }
                tokio::time::sleep(Duration::from_millis(if wait == 0 {
                    1_000
                } else {
                    wait.min(1_000)
                }))
                .await;
            }
        });
    }
}

fn protocol_unsupported(model: &str) -> Refusal {
    let mut error = permanent("protocol_unsupported");
    error
        .detail
        .members
        .insert("protocol".into(), "gemini_live".into());
    error.detail.members.insert("model".into(), model.into());
    error
}

pub(super) fn binding(record: &Record) -> Result<&GeminiBinding, Refusal> {
    match &record.work {
        Work::Gemini(binding) => Ok(binding),
        _ => Err(storage()),
    }
}

fn pending_bound(record: &Record) -> Result<u64, Refusal> {
    let bound = gemini_bound(record)?;
    if binding(record)?.attached.is_some() {
        return Err(permanent("call_id_reuse"));
    }
    Ok(bound)
}

pub(super) fn gemini_bound(record: &Record) -> Result<u64, Refusal> {
    let binding = binding(record)?;
    if record.terminal {
        return Err(
            if binding.end_reason == Some(GeminiPendingEnd::AdmissionLapsed) {
                crate::realtime::admission_lapsed()
            } else {
                permanent("call_id_reuse")
            },
        );
    }
    Ok(if binding.attached.is_some() {
        record.admission.pin.lease_valid_until_ms
    } else {
        record.admission.pin.admission_valid_until_ms
    })
}

async fn release_hold(hold: Option<LiveHold>) {
    if let Some(hold) = hold {
        hold.release().await;
    }
}
