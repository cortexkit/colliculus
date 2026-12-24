//! The way into `realtime.token`, and what every new call asks of the spending
//! tracker first.

use super::*;
use colliculus_core::{
    budget::{self, Attribution, LiveHold},
    jobs::PendingKey,
};
use colliculus_engines::gemini_live::LiveModel;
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
