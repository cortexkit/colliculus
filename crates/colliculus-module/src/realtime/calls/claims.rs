//! One claim per (principal, call_id) serves every protocol whose vendor call
//! Voice and Media creates itself (`gemini_live` and `openai_live`). Token
//! requests for such a call wait on its claim and then pick their path from the
//! call already recorded, so two requests for one call id never both create a
//! vendor call, whatever model each one names.

use super::*;
use colliculus_core::budget::Attribution;
use colliculus_engines::{gemini_live, openai_live};
use cortexkit_role_media::usage::UsageDevice;

type CallKey = (String, String);
type Turn = Arc<tokio::sync::Mutex<()>>;

#[derive(Default)]
pub(super) struct Claims(Mutex<HashMap<CallKey, Turn>>);

pub(super) struct Claim {
    pub(super) service: Arc<Calls>,
    pub(super) key: CallKey,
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
        let mut claims = self.service.claims.0.lock().unwrap();
        // The map and this claim are the only owners once the last waiter leaves.
        if Arc::strong_count(&self.turn) == 2 {
            claims.remove(&self.key);
        }
    }
}

pub(super) struct TokenInput {
    pub(super) request: TokenRequest,
    pub(super) lane: Lane,
    pub(super) device: Option<UsageDevice>,
    pub(super) attribution: Attribution,
    pub(super) ttl_ms: Option<u64>,
}

impl Calls {
    pub(super) fn claim(self: &Arc<Self>, principal: &str, call_id: &str) -> Claim {
        let key = (principal.to_owned(), call_id.to_owned());
        let mut claims = self.claims.0.lock().unwrap();
        let turn = claims.entry(key.clone()).or_default().clone();
        let guard = turn.clone().try_lock_owned().ok();
        Claim {
            service: self.clone(),
            key,
            turn,
            guard,
        }
    }

    /// Whether a token request goes through the claim rather than today's
    /// unclaimed OpenAI Realtime path. A call already claimed or recorded as
    /// `gemini_live` or `openai_live` keeps its own protocol's path whatever
    /// model the request names; only a call with neither is routed by model.
    pub(crate) fn routes_by_call(
        &self,
        principal: &str,
        request: &TokenRequest,
    ) -> Result<bool, Refusal> {
        Ok(gemini_live::LiveModel::from_name(&request.model).is_some()
            || request.model == openai_live::MODEL
            || self
                .claims
                .0
                .lock()
                .unwrap()
                .contains_key(&(principal.into(), request.call_id.clone()))
            || matches!(
                self.store.call_protocol(principal, &request.call_id)?,
                Some(CallProtocol::GeminiLive | CallProtocol::OpenAiLive)
            ))
    }

    pub(super) async fn claimed_token(
        self: &Arc<Self>,
        principal: &str,
        input: TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let mut claim = self.claim(principal, &input.request.call_id);
        let (send, receive) = oneshot::channel();
        // A dropped request must not abandon an admission or an in-flight create.
        self.spawn(async move {
            claim.wait().await;
            let _ = send.send(claim.service.issue_claimed(&claim.key.0, input).await);
        });
        receive.await.map_err(|_| unavailable())?
    }

    /// Runs while holding the call's claim, so the record read here cannot
    /// change protocol before this request finishes.
    async fn issue_claimed(
        self: &Arc<Self>,
        principal: &str,
        input: TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let request = &input.request;
        if let Some(record) = self
            .store
            .openai_live_binding(principal, &request.call_id)?
        {
            return self.repeat_openai_live(&record, request).await;
        }
        if request.model == openai_live::MODEL
            && self
                .store
                .gemini_binding(principal, &request.call_id)?
                .is_none()
        {
            return self.fresh_openai_live(principal, &input).await;
        }
        // Gemini serves its own calls and model, and hands any other request
        // without a Gemini call to today's OpenAI Realtime path.
        self.issue_gemini(principal, input).await
    }
}

pub(super) fn protocol_unsupported(protocol: &CallProtocol, model: &str) -> Refusal {
    let mut error = permanent("protocol_unsupported");
    error
        .detail
        .members
        .insert("protocol".into(), protocol.as_str().into());
    error.detail.members.insert("model".into(), model.into());
    error
}
