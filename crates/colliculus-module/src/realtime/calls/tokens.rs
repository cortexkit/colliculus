//! The way into `realtime.token`, and what every new call asks of the spending
//! tracker first.

use super::*;
use colliculus_core::{
    budget::{self, Attribution, LiveHold},
    jobs::PendingKey,
};
use cortexkit_role_media::usage::UsageDevice;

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
        attribution: Attribution,
        token_max_ttl_ms: Option<u64>,
    ) -> Result<TokenAnswer, Refusal> {
        crate::realtime::check_token_members(&request)?;
        let input = claims::TokenInput {
            request,
            lane: lane.clone(),
            device,
            attribution,
            ttl_ms: token_max_ttl_ms,
        };
        self.claimed_token(principal, input).await
    }

    // Reserve only after catalog eligibility has been checked and before any fork or admission.
    pub(super) async fn reserve_gemini_budget(
        &self,
        principal: &str,
        request: &TokenRequest,
        attribution: &Attribution,
        entry: &crate::catalog::CatalogEntry,
    ) -> Result<Option<LiveHold>, Refusal> {
        self.reserve_token_budget(
            principal,
            request,
            attribution,
            crate::budget::live_minute(entry),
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

pub(super) fn availability(reason: &str) -> Refusal {
    crate::catalog::unavailable(reason)
}
