//! Preflight search for a paying key, before any provider work starts.

use super::RoutingService;
use crate::clock::Clock;
use async_trait::async_trait;
use cortexkit_role_budget::NEW_SPEND_CHECK_WAIT;
use cortexkit_role_media::errors::Failure;
use cortexkit_role_routing::{
    account::{
        AccountForAnswer, AccountForRequest, OtherKey, ADMISSION_ID_MAX_CHARS, MAX_LIMITED_KEYS,
    },
    account_release::AccountReleaseRequest,
    capabilities::{ACCOUNT_RELEASE, MEDIA_OTHER_KEY},
};
use sha2::{Digest, Sha256};
use std::{future::Future, time::Duration};
use tokio::time::{timeout_at, Instant};

pub struct KeyRefusal<E> {
    pub error: E,
    pub own_limit: bool,
}

impl<E> KeyRefusal<E> {
    pub fn terminal(error: E) -> Self {
        Self {
            error,
            own_limit: false,
        }
    }
}

#[async_trait]
pub trait PayingKeyCheck: Send {
    type Allowed;
    type Error;

    fn durable_refusal(_error: &Self::Error) -> Option<Failure> {
        None
    }

    async fn paying_key_check(
        &mut self,
        credential_id: &str,
        until: Instant,
    ) -> Result<Self::Allowed, KeyRefusal<Self::Error>>;
}

/// A provisional question. The owner of the admission installs a valid grant
/// before returning it, and only then gives up the former one.
pub struct Replacement {
    pub current_id: String,
    pub limited_keys: Vec<String>,
    pub until: Instant,
    pub can_release: bool,
    pub progress: Option<Box<JobSearch>>,
}

/// A queued job may outlive this process while its spend answer is in flight.
/// Its new admission holds the exact key to repeat and the refusal to return if
/// no later key has room.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct JobSearch {
    pub first_refusal: Failure,
    pub limited_keys: Vec<String>,
    pub deadline_ms: u64,
}

pub struct SearchStart<E> {
    pub deadline: Instant,
    pub earlier: Option<(E, Vec<String>)>,
}

impl<E> From<Instant> for SearchStart<E> {
    fn from(deadline: Instant) -> Self {
        Self {
            deadline,
            earlier: None,
        }
    }
}

pub type KeepGrant = Box<dyn FnOnce(&AccountForAnswer) -> bool + Send>;

impl Replacement {
    pub fn question(&self, original: &AccountForRequest) -> AccountForRequest {
        // Recreate the same id after a lost reply. Bound its length without losing
        // the conversation prefix that a live call uses for renewal.
        let body = serde_json::json!([self.current_id, self.limited_keys]);
        let digest = Sha256::digest(body.to_string());
        let suffix = format!(
            "k-{:032x}",
            u128::from_be_bytes(digest[..16].try_into().unwrap())
        );
        let prefix = self.current_id.rsplit_once('/').map_or("other", |(p, _)| p);
        let mut question = original
            .clone()
            .with_other_key(OtherKey::new(&self.current_id, self.limited_keys.clone()));
        question.admission_id =
            if prefix.chars().count() + 1 + suffix.len() <= ADMISSION_ID_MAX_CHARS {
                format!("{prefix}/{suffix}")
            } else {
                format!("other/{suffix}")
            };
        question
    }

    pub fn accepts(
        &self,
        question: &AccountForRequest,
        grant: &AccountForAnswer,
        now_ms: u64,
    ) -> bool {
        Instant::now() < self.until
            && now_ms < grant.pin.admission_valid_until_ms
            && grant.admission.id == question.admission_id
            && grant.account.provider == question.provider
            && !grant.account.credential_id.is_empty()
            && !self.limited_keys.contains(&grant.account.credential_id)
    }
}

/// Ask again under the same id if the transport lost the answer. A definite
/// refusal is final, even if the remaining time could fit another question.
pub async fn ask(
    routing: &dyn RoutingService,
    question: AccountForRequest,
) -> Option<AccountForAnswer> {
    match routing.account_for(question.clone()).await {
        Ok(grant) => Some(grant),
        Err(error) if error.code == "routing_unavailable" => {
            routing.account_for(question).await.ok()
        }
        Err(_) => None,
    }
}

pub async fn release(routing: &dyn RoutingService, can_release: bool, admission_id: &str) {
    if can_release {
        let _ = routing
            .account_release(AccountReleaseRequest::new(admission_id))
            .await;
    }
}

/// Live setup has no started record yet. Its caller owns the current admission
/// in memory until the first usage write and owns cleanup on cancellation.
pub async fn replace_live_key(
    routing: &dyn RoutingService,
    clock: &dyn Clock,
    original: &AccountForRequest,
    replacement: Replacement,
) -> Option<AccountForAnswer> {
    let question = replacement.question(original);
    let grant = timeout_at(replacement.until, ask(routing, question.clone()))
        .await
        .ok()??;
    if replacement.accepts(&question, &grant, clock.now_ms()) {
        Some(grant)
    } else {
        let _ = timeout_at(
            replacement.until,
            release(routing, replacement.can_release, &question.admission_id),
        )
        .await;
        None
    }
}

struct SearchLog {
    limited: usize,
    found: bool,
}

impl Drop for SearchLog {
    fn drop(&mut self) {
        if self.limited != 0 {
            tracing::info!(
                limited_key_count = self.limited,
                has_alternative = self.found,
                "searched for another paying key"
            );
        }
    }
}

/// Run one search under the initial check's deadline. A later key can shorten
/// that deadline but never extend it.
pub async fn check<C, F, G>(
    check: &mut C,
    routing: &dyn RoutingService,
    clock: &dyn Clock,
    admission: &mut AccountForAnswer,
    start: impl Into<SearchStart<C::Error>>,
    mut replace: impl FnMut(Replacement) -> F,
    mut replaced: impl FnMut(AccountForAnswer, bool, Instant) -> G,
) -> Result<C::Allowed, C::Error>
where
    C: PayingKeyCheck + ?Sized,
    F: Future<Output = Option<AccountForAnswer>>,
    G: Future<Output = ()>,
{
    let start = start.into();
    let validity = |answer: &AccountForAnswer| {
        Instant::now()
            + Duration::from_millis(
                answer
                    .pin
                    .admission_valid_until_ms
                    .saturating_sub(clock.now_ms()),
            )
    };
    let deadline = start
        .deadline
        .min(Instant::now() + NEW_SPEND_CHECK_WAIT)
        .min(validity(admission));
    let mut logged = SearchLog {
        limited: 0,
        found: false,
    };
    let (mut first, mut limited_keys) = start
        .earlier
        .map_or_else(|| (None, Vec::new()), |(first, keys)| (Some(first), keys));
    let mut capability = None;
    loop {
        let until = deadline.min(validity(admission));
        let key = &admission.account.credential_id;
        match check.paying_key_check(key, until).await {
            Ok(allowed) => {
                logged.found = first.is_some();
                return Ok(allowed);
            }
            Err(error) if !error.own_limit => return Err(error.error),
            Err(error) => {
                first.get_or_insert(error.error);
            }
        }
        if limited_keys.contains(key) {
            break;
        }
        if logged.limited != 0 {
            logged.limited = limited_keys.len() + 1;
        }
        if limited_keys.len() == MAX_LIMITED_KEYS {
            break;
        }
        limited_keys.push(key.clone());
        if Instant::now() >= until {
            break;
        }
        let can_release = if let Some(value) = capability {
            value
        } else {
            let Ok(Some(groups)) = timeout_at(until, routing.capability_groups()).await else {
                break;
            };
            if !groups.iter().any(|group| group == MEDIA_OTHER_KEY) {
                break;
            }
            let value = groups.iter().any(|group| group == ACCOUNT_RELEASE);
            capability = Some(value);
            value
        };
        logged.limited = limited_keys.len();
        let progress = first
            .as_ref()
            .and_then(C::durable_refusal)
            .map(|first_refusal| {
                Box::new(JobSearch {
                    first_refusal,
                    limited_keys: limited_keys.clone(),
                    deadline_ms: clock.now_ms().saturating_add(
                        until.saturating_duration_since(Instant::now()).as_millis() as u64,
                    ),
                })
            });
        let Some(next) = replace(Replacement {
            current_id: admission.admission.id.clone(),
            limited_keys: limited_keys.clone(),
            until,
            can_release,
            progress,
        })
        .await
        else {
            break;
        };
        // Reject repeated keys even if a routing implementation failed to validate it.
        if limited_keys.contains(&next.account.credential_id) {
            break;
        }
        replaced(std::mem::replace(admission, next), can_release, until).await;
    }
    Err(first.expect("only a key's own refusal starts a search"))
}

#[cfg(test)]
mod tests;
