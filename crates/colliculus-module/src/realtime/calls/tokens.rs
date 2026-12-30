//! The way into `realtime.token`, and what every new call asks of the spending
//! tracker first.

use super::*;
use colliculus_core::{
    budget::{self, Attribution, LiveHold, LiveKeyCheck},
    jobs::PendingKey,
    routing::other_key,
};
use colliculus_engines::gemini_live::LiveModel;

impl Calls {
    /// A request without the route's checks, which looks the agent up itself.
    #[cfg(all(test, feature = "test-fakes"))]
    pub(super) async fn token(
        self: &Arc<Self>,
        principal: &str,
        request: TokenRequest,
        lane: &Lane,
    ) -> Result<TokenAnswer, Refusal> {
        let names = match &self.front {
            Some(front) => front.directory.registered_names().await.unwrap_or_default(),
            None => Default::default(),
        };
        let agent = names
            .agents
            .into_iter()
            .find(|agent| agent.agent_id == request.agent_id)
            .unwrap_or_else(|| colliculus_core::context::RegisteredAgent {
                agent_id: request.agent_id.clone(),
                display_name: String::new(),
                workspace_id: None,
            });
        let input = claims::TokenInput {
            request,
            agent,
            lane: lane.clone(),
            device: None,
            attribution: Attribution::default(),
            ttl_ms: crate::describe::EngineCatalog::from_engines(vec![])
                .facts
                .token_max_ttl_ms,
            caller: None,
        };
        self.token_from_route(principal, input).await
    }

    pub(crate) async fn token_from_route(
        self: &Arc<Self>,
        principal: &str,
        input: claims::TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        crate::realtime::check_token_members(&input.request)?;
        let opened = (
            input.request.call_id.clone(),
            input.request.agent_id.clone(),
            input.request.model.clone(),
        );
        let answer = self.claimed_token(principal, input).await?;
        // Also for each renewal. Without it a call that went well leaves no trace, and
        // nobody can tell later which model it ran on.
        let (call_id, agent_id, model) = opened;
        tracing::info!(call_id, agent_id, model, "call permission given");
        Ok(answer)
    }

    // Reserve only after catalog eligibility has been checked and before any fork or admission.
    pub(super) async fn reserve_gemini_budget(
        &self,
        principal: &str,
        model: LiveModel,
        request: &TokenRequest,
        attribution: &Attribution,
        entry: &crate::catalog::CatalogEntry,
        key: Option<String>,
    ) -> Result<Option<LiveHold>, Refusal> {
        self.reserve_token_budget(
            principal,
            request,
            attribution,
            match model {
                LiveModel::Live1 => crate::budget::live_minute(entry),
                LiveModel::Duplex1 => crate::budget::duplex_minute(entry),
            },
            key,
        )
        .await
    }

    pub(super) async fn reserve_token_budget(
        &self,
        principal: &str,
        request: &TokenRequest,
        attribution: &Attribution,
        cost: Option<u64>,
        key: Option<String>,
    ) -> Result<Option<LiveHold>, Refusal> {
        Ok(if self.budget.enabled() {
            let until = tokio::time::Instant::now() + budget::LIVE_START_WAIT;
            let pending = PendingKey::live(
                "realtime.token",
                principal,
                Some(&request.agent_id),
                &request.model,
            )?;
            let check = attribution
                .request(
                    budget::mint_request_id(),
                    cost,
                    Some(request.decision_id.clone()),
                )
                .with_outage_allowance(true)
                .with_key(key);
            Some(
                pending
                    .start_live(
                        &self.inputs.store,
                        self.inputs.clock.as_ref(),
                        &self.budget,
                        check,
                        until,
                    )
                    .await?,
            )
        } else {
            None
        })
    }

    /// Once routing has chosen the key that pays for a new call, that key's limits
    /// are checked as well. A refusal gives the admission back; the caller
    /// releases the hold.
    pub(super) async fn check_paying_key(
        &self,
        hold: &mut Option<LiveHold>,
        admission: &mut AccountForAnswer,
        route: &cortexkit_role_routing::account::AccountForRequest,
        input: &claims::TokenInput,
    ) -> Result<(), Refusal> {
        let unanswered = || budget::refusal(&budget::CheckRefusal::Unavailable(None), self.now());
        let checked = tokio::select! {
            biased;
            _ = input.caller_left() => Err(unanswered()),
            result = async {
                match hold {
                    Some(hold) => {
                        let routing = &self.inputs.routing;
                        let clock = self.inputs.clock.as_ref();
                        let until = hold.key_check_deadline();
                        other_key::check(
                            &mut LiveKeyCheck(hold, clock), routing.as_ref(), clock, admission, until,
                            |replacement| super::super::observations::take_replacement(
                                &self.inputs, route.clone(), replacement, |task| self.spawn(task),
                            ),
                            |old, can_release, until| super::super::observations::retire_unused(
                                &self.inputs, old, can_release, until, |task| self.spawn(task),
                            ),
                        ).await
                    },
                    None => Ok(()),
                }
            } => result,
        };
        let checked = checked.and_then(|()| {
            if self.now() >= admission.pin.admission_valid_until_ms {
                Err(unanswered())
            } else {
                Ok(())
            }
        });
        checked.inspect_err(|_| {
            self.release(admission.clone());
        })
    }
}

/// The key and the id a call's admission is asked under. The key names the
/// call only by its principal and `call_id`, never by its model, so routing
/// sees one conversation per call.
pub(super) fn admission_ids(principal: &str, call_id: &str) -> (String, String) {
    // These fixed ASCII keys sort canonically; serde_json escapes every value.
    let identity = serde_json::json!({"call_id": call_id, "principal": principal});
    let key = format!("call:{:x}", Sha256::digest(identity.to_string()));
    let id = format!("{key}/t/{}", uuid::Uuid::new_v4().simple());
    (key, id)
}

/// The key a renewal repeats: the one its admission was asked under.
pub(super) fn admission_key(admission_id: &str) -> &str {
    admission_id
        .split_once("/t/")
        .map_or(admission_id, |(key, _)| key)
}

pub(super) fn availability(reason: &str) -> Refusal {
    crate::catalog::unavailable(reason)
}
