//! One claim per (principal, call_id). Token requests for a call wait on its
//! claim and then pick their path from the call already recorded, so two requests
//! for one call id never both create a vendor call, whatever model each one names.

use super::*;
use colliculus_core::{budget::Attribution, context::RegisteredAgent};
use colliculus_engines::{gemini_live, openai_live};
use cortexkit_role_media::usage::UsageDevice;
use futures_util::FutureExt;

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

/// A `realtime.token` request with what its route knows about it.
pub(crate) struct TokenInput {
    pub(crate) request: TokenRequest,
    /// The directory entry the request was checked against.
    pub(crate) agent: RegisteredAgent,
    pub(crate) lane: Lane,
    pub(crate) device: Option<UsageDevice>,
    pub(crate) attribution: Attribution,
    pub(crate) ttl_ms: Option<u64>,
    pub(crate) caller: Option<tokio::sync::watch::Receiver<()>>,
}

impl TokenInput {
    pub(super) fn caller_has_left(&self) -> bool {
        self.caller_left().now_or_never().is_some()
    }

    pub(super) async fn caller_left(&self) {
        if let Some(mut caller) = self.caller.clone() {
            let _ = caller.changed().await;
        } else {
            std::future::pending().await
        }
    }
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

    pub(super) async fn claimed_token(
        self: &Arc<Self>,
        principal: &str,
        mut input: TokenInput,
    ) -> Result<TokenAnswer, Refusal> {
        let mut claim = self.claim(principal, &input.request.call_id);
        let (send, receive) = oneshot::channel();
        let (_caller, present) = tokio::sync::watch::channel(());
        input.caller = Some(present);
        // A dropped request ends the spending wait, but setup must still give
        // back anything it already took before the caller left.
        self.spawn(async move {
            tokio::select! {
                biased;
                _ = input.caller_left() => return,
                _ = claim.wait() => {},
            }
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
            return self.repeat_openai_live(&record, &input).await;
        }
        if let Some(record) = self.store.gemini_binding(principal, &request.call_id)? {
            return self.repeat_gemini(record, &input).await;
        }
        self.available(principal, &request.call_id)?;
        if let Some(model) = gemini_live::LiveModel::from_name(&request.model) {
            return self.fresh_gemini(principal, model, &input).await;
        }
        match request.model.as_str() {
            openai_live::MODEL => self.fresh_openai_live(principal, &input).await,
            _ => Err(unsupported("model")),
        }
    }
}

/// A repeat asks for the recorded call only when it names the same model, agent
/// and purpose. The vendor call already runs with those, so any other request is
/// refused and the call goes on.
pub(super) fn check_same_call(
    record: &Record,
    agent_id: &str,
    purpose: &RealtimePurpose,
    request: &TokenRequest,
) -> Result<(), Refusal> {
    if request.model != record.usage.model
        || request.agent_id != agent_id
        || request.purpose != *purpose
    {
        return Err(permanent("call_id_reuse"));
    }
    Ok(())
}

/// The protocol is the model's; a request that doesn't offer it holds nothing.
pub(super) fn check_protocol(
    request: &TokenRequest,
    protocol: &CallProtocol,
) -> Result<(), Refusal> {
    if request.offers_protocol(protocol) {
        return Ok(());
    }
    let mut error = permanent("protocol_unsupported");
    let members = &mut error.detail.members;
    members.insert("protocol".into(), protocol.as_str().into());
    members.insert("model".into(), request.model.as_str().into());
    Err(error)
}
