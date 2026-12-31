use super::super::{
    claims::{check_protocol, check_same_call, TokenInput},
    *,
};
use super::{front::LiveFront, renewal::RenewalGate, STORE_RETRY};
use colliculus_core::{
    budget::{LiveHold, ReleaseUse},
    realtime::{call_record_id, GeminiBinding, GeminiPass, GeminiPendingEnd, GeminiSetup},
};
use colliculus_engines::{
    gemini_live::{
        CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel, PassLifetime,
    },
    rows::Family,
};
use cortexkit_role_media::usage::{UsageCaller, UsagePurpose};
use cortexkit_role_routing::account::AccountPin;

/// How often a call that hasn't started looks at its bound.
const PENDING_CHECK: Duration = Duration::from_secs(1);

pub(in crate::realtime::calls) struct PendingResources {
    pub(super) agent_name: String,
    /// The trust period the call's vendor address was read in.
    pub(super) trust_id: Option<String>,
    pub(super) permit: Option<Permit>,
    // Extension still needs the live hold's request, but release belongs to the record.
    pub(super) hold: Option<LiveHold>,
    pub(in crate::realtime::calls) fork: front::Fork,
    pub(super) renewing: RenewalGate,
}

impl Calls {
    /// A first request for this call id. Runs while holding the call's claim.
    pub(in crate::realtime::calls) async fn fresh_gemini(
        self: &Arc<Self>,
        principal: &str,
        model: LiveModel,
        input: &TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        check_protocol(&input.request, &CallProtocol::GeminiLive)?;
        let ttl_ms = input.ttl_ms.ok_or_else(storage)?;
        let engine = self.gemini_engine(model)?;
        let (record, front) = self.begin_gemini_token(principal, model, input).await?;
        self.watch_gemini_pending(&record, engine.clone());
        let record = self
            .create_gemini_interaction(&record, &engine, &front, input)
            .await?;
        self.mint_gemini_pass(&record, &engine, &input.request, ttl_ms)
            .await
    }

    /// A request for a recorded call, before or after `call_started`. It renews the
    /// call's one admission, which nothing else does, and mints another pass for
    /// the same interaction. Runs while holding the call's claim.
    pub(in crate::realtime::calls) async fn repeat_gemini(
        self: &Arc<Self>,
        record: Record,
        input: &TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let request = &input.request;
        let bound = binding(&record)?;
        if record.terminal {
            return Err(permanent("call_id_reuse"));
        }
        let engine = live_model(&record).and_then(|model| self.gemini_engine(model));
        if let (None, Ok(engine)) = (&bound.attached, &engine) {
            // The timer that ends a lapsed call may be late. This request came
            // after the lapse all the same, so it names a call that has ended.
            self.check_gemini_pending(&record, engine)
                .map_err(|error| {
                    if error.code == "admission_lapsed" {
                        permanent("call_id_reuse")
                    } else {
                        error
                    }
                })?;
        }
        check_same_call(&record, &bound.agent_id, &bound.purpose, request)?;
        check_protocol(request, &CallProtocol::GeminiLive)?;
        self.check_repeat_privacy(&record)?;
        let ttl_ms = input.ttl_ms.ok_or_else(storage)?;
        let engine = engine?;
        let record = self.renew_gemini_admission(&record, &engine).await?;
        self.mint_gemini_pass(&record, &engine, request, ttl_ms)
            .await
    }

    pub(super) fn gemini_engine(
        &self,
        model: LiveModel,
    ) -> Result<Arc<dyn GeminiLiveEngine>, Refusal> {
        #[cfg(all(test, feature = "test-fakes"))]
        if let Some(engine) = self.gemini_adapter.lock().unwrap().clone() {
            return Ok(engine);
        }
        self.inputs
            .rows
            .iter()
            .find(|row| row.family == Family::GeminiLive && row.engine.model == model.name())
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
        model: LiveModel,
        input: &TokenInput,
    ) -> Result<(Record, LiveFront), Refusal> {
        let request = &input.request;
        let row = self
            .inputs
            .rows
            .iter()
            .find(|row| row.family == Family::GeminiLive && row.engine.model == model.name())
            .ok_or_else(|| unsupported("model"))?;
        self.check_privacy(row.engine.local)?;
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
            .record(provider, model.name())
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
            .ok_or_else(|| tokens::availability("no_catalog"))?;
        let key = self.budget.only_key(provider, &declared.account_provider);
        let mut hold = tokio::select! {
            biased;
            _ = input.caller_left() => return Err(unavailable()),
            hold = self.reserve_gemini_budget(principal, model, request, &input.attribution, &entry, key) => hold?,
        };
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
                self.gemini_front_pack(
                    principal,
                    model,
                    &input.agent,
                    request.languages.as_deref().unwrap_or_default(),
                    &request.call_id,
                ),
            )
            .await
            .map_err(|_| part_unavailable())??;
            let permit = input.lane.acquire()?;
            let record_id = call_record_id(principal, &request.call_id, provider, model.name());
            let (conversation, admission_id) = tokens::admission_ids(principal, &request.call_id);
            let route = AccountForRequest::new(
                declared.account_provider,
                model.name(),
                conversation,
                admission_id,
            )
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
                provider.clone(),
                model.name().into(),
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
            let setup = GeminiSetup {
                agent_id: request.agent_id.clone(),
                purpose: request.purpose.clone(),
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
                                agent_name: front.agent_name.clone(),
                                trust_id,
                                permit: Some(permit),
                                hold: hold.take(),
                                fork: fork.clone(),
                                renewing: RenewalGate::default(),
                            },
                        );
                        (record, front)
                    })
            };
            match written {
                Ok(record) => Ok(record),
                Err(error) => {
                    self.release(admission);
                    if let Some(hold_id) = hold_id {
                        let _ = self.budget.release(&hold_id, ReleaseUse::NothingSent).await;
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
        input: &TokenInput,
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
        if input.caller_has_left() {
            return self.fail_gemini_setup(
                record,
                engine,
                GeminiPendingEnd::CreateRefused,
                None,
                unavailable(),
            );
        }
        let id = match engine
            .create(CreateRequest {
                model: live_model(record)?,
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
            let (service, record, engine) = (self.clone(), record.clone(), engine.clone());
            let interaction_id = interaction_id.to_owned();
            // The phone's answer doesn't wait for a revoke that may need several tries.
            self.spawn(async move {
                service
                    .revoke_gemini_pass(&record, &interaction_id, engine.as_ref(), &pass)
                    .await;
            });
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
            CallProtocol::GeminiLive,
        )
        .with_connect_url(minted.connect_url.expose().into())
        .with_interaction_id(interaction_id.into()))
    }

    async fn gemini_spend_credential(
        self: &Arc<Self>,
        record: &Record,
        engine: &Arc<dyn GeminiLiveEngine>,
    ) -> Result<EngineCredential, Refusal> {
        let bound = self.check_gemini_spend_bound(record, engine)?;
        let trust_id = self.gemini_trust_id(&record.usage.record_id);
        let credential = tokio::time::timeout(
            self.timeout(),
            self.credential(
                &record.usage.provider,
                &record.admission.account.credential_id,
                &record.base_url,
                Some(bound),
                KeyUse::Send(trust_id.as_deref()),
            ),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable()));
        self.check_gemini_spend_bound(record, engine)?;
        credential
    }

    fn gemini_trust_id(&self, record_id: &str) -> Option<String> {
        // An attach moves the call from the first map to the second while it
        // holds both, so this order can't miss it.
        let pending = self
            .gemini_pending
            .lock()
            .unwrap()
            .get(record_id)
            .map(|resources| resources.trust_id.clone());
        pending
            .or_else(|| {
                self.gemini_live
                    .lock()
                    .unwrap()
                    .get(record_id)
                    .map(|live| live.trust_id.clone())
            })
            .flatten()
    }

    pub(super) fn check_gemini_spend_bound(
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
                &current.usage.record_id,
                &mut pending,
                Some(engine.clone()),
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
        let (reason, error) = if self.now() >= bound {
            (
                GeminiPendingEnd::AdmissionLapsed,
                crate::realtime::admission_lapsed(),
            )
        } else {
            (reason, error)
        };
        self.finish_gemini_setup(
            &current.usage.record_id,
            &mut pending,
            Some(engine.clone()),
            reason,
            evidence,
        )?;
        Err(error)
    }

    pub(super) fn current_gemini(&self, record: &Record) -> Result<Record, Refusal> {
        self.store
            .gemini_binding(
                &record.usage.principal,
                record.usage.call_id.as_deref().ok_or_else(storage)?,
            )?
            .ok_or_else(storage)
    }

    /// Ends a call that was never attached. The caller holds the map's lock, which
    /// attach and expiry take too, so only one of them gets the resources.
    pub(super) fn finish_gemini_setup(
        self: &Arc<Self>,
        id: &str,
        pending: &mut HashMap<String, PendingResources>,
        engine: Option<Arc<dyn GeminiLiveEngine>>,
        reason: GeminiPendingEnd,
        evidence: Option<AccountObserveRequest>,
    ) -> Result<(), Refusal> {
        let mut resources = pending.get_mut(id);
        let renewing = resources.as_ref().map(|held| held.renewing.clone());
        self.end_gemini_pending(
            id,
            reason,
            evidence,
            resources
                .as_mut()
                .map_or(&mut None, |held| &mut held.permit),
            renewing,
            engine,
        )?;
        pending.remove(id);
        Ok(())
    }

    /// Ends the call when its admission lapses, or its time to start runs out,
    /// before `call_started`. A repeat puts the first moment off and the first pass
    /// sets the second, so the bound is read again each time.
    fn watch_gemini_pending(self: &Arc<Self>, record: &Record, engine: Arc<dyn GeminiLiveEngine>) {
        let record = record.clone();
        let service = self.clone();
        self.spawn(async move {
            loop {
                if !service
                    .gemini_pending
                    .lock()
                    .unwrap()
                    .contains_key(&record.usage.record_id)
                {
                    return;
                }
                let wait = match service.check_gemini_pending(&record, &engine) {
                    Ok(bound) => Duration::from_millis(bound.saturating_sub(service.now())),
                    Err(error) if error.code == "storage_unavailable" => STORE_RETRY,
                    Err(_) => return,
                };
                tokio::time::sleep(wait.min(PENDING_CHECK)).await;
            }
        });
    }
}

pub(super) fn binding(record: &Record) -> Result<&GeminiBinding, Refusal> {
    match &record.work {
        Work::Gemini(binding) => Ok(binding),
        _ => Err(storage()),
    }
}

/// The Google model the call was created with, whatever a later request names.
pub(super) fn live_model(record: &Record) -> Result<LiveModel, Refusal> {
    LiveModel::from_name(&record.usage.model).ok_or_else(storage)
}

fn pending_bound(record: &Record) -> Result<u64, Refusal> {
    let bound = gemini_bound(record)?;
    if binding(record)?.attached.is_some() {
        return Err(permanent("call_id_reuse"));
    }
    Ok(bound)
}

/// When the call ends unless its permission is renewed or, before `call_started`,
/// the call starts. A request that is being answered while the call ends learns
/// whether a lapse ended it.
pub(super) fn gemini_bound(record: &Record) -> Result<u64, Refusal> {
    if record.terminal {
        return Err(
            if binding(record)?.end_reason == Some(GeminiPendingEnd::AdmissionLapsed) {
                crate::realtime::admission_lapsed()
            } else {
                permanent("call_id_reuse")
            },
        );
    }
    pin_bound(record, &record.admission.pin)
}

/// Routing names two times: one for work that has not started, one for running work.
pub(super) fn pin_bound(record: &Record, pin: &AccountPin) -> Result<u64, Refusal> {
    let binding = binding(record)?;
    Ok(if binding.attached.is_some() {
        pin.lease_valid_until_ms
    } else {
        binding.unstarted_until_ms(pin.admission_valid_until_ms)
    })
}

async fn release_hold(hold: Option<LiveHold>) {
    if let Some(hold) = hold {
        hold.release().await;
    }
}
