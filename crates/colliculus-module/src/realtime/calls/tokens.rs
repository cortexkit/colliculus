//! The way into `realtime.token`, and what every new call asks of the spending
//! tracker first.

use super::*;
use colliculus_core::{
    budget::{self, Attribution, LiveHold},
    jobs::PendingKey,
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
        };
        self.token_from_route(principal, input).await
    }

    pub(crate) async fn token_from_route(
        self: &Arc<Self>,
        principal: &str,
        input: claims::TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        crate::realtime::check_token_members(&input.request)?;
        self.claimed_token(principal, input).await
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
        attribution: &Attribution,
        cost: Option<u64>,
    ) -> Result<Option<LiveHold>, Refusal> {
        Ok(if self.budget.enabled() {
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
