//! Following a job that a provider works on for minutes.
//!
//! The provider accepts the job, answers with its number and is then asked until the
//! job is over. From that answer on the job costs money, whatever happens here. So
//! what it takes to go on is saved before the first question, and a question that
//! gets no usable answer is asked again. The request that starts the work is never
//! repeated: the provider may have accepted it although its answer got lost, and
//! would then do the work, and charge for it, twice.

use super::{
    common::{self, Outcome},
    http, CancelSlot, EngineCredential, EngineFailure,
};
use cortexkit_role_media::errors::{Failure, Refusal, RefusalClass};
use reqwest::{header::HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use std::{future::Future, time::Duration};

/// How long one question may take. A connection that died while the computer slept
/// would otherwise hold up the job until the operating system gives it up.
pub(crate) const QUESTION: Duration = Duration::from_secs(30);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
const REFERENCE_BYTES: usize = 4 * 1024;

pub(crate) const VIDEO_LIMIT: Duration = Duration::from_secs(30 * 60);
pub(crate) const IMAGE_LIMIT: Duration = Duration::from_secs(10 * 60);

/// Providers need longer for a longer recording, and it has to be uploaded first.
pub(crate) fn transcription_limit(recording_ms: u64) -> Duration {
    Duration::from_secs(15 * 60) + Duration::from_millis(recording_ms / 4)
}

/// Why an answer brought neither a result nor the news that the work goes on.
pub(crate) struct Miss {
    failure: Box<EngineFailure>,
    kind: MissKind,
}

enum MissKind {
    Over,
    Refused,
    Lost { retry_after: Option<Duration> },
}

impl Miss {
    /// The provider says that the job has ended without a result.
    pub(crate) fn over(failure: EngineFailure) -> Self {
        Self {
            failure: Box::new(failure),
            kind: MissKind::Over,
        }
    }

    /// The question or its answer got lost, which says nothing about the job.
    pub(crate) fn lost(failure: EngineFailure) -> Self {
        Self {
            failure: Box::new(failure),
            kind: MissKind::Lost { retry_after: None },
        }
    }

    /// For an answer with an error status. A provider that is overloaded, or a server
    /// in between that fails, says nothing about the job either.
    pub(crate) fn from_status(
        status: StatusCode,
        headers: &HeaderMap,
        failure: EngineFailure,
    ) -> Self {
        if !matches!(status.as_u16(), 408 | 425 | 429 | 500..=599) {
            return failure.into();
        }
        Self {
            failure: Box::new(failure),
            kind: MissKind::Lost {
                retry_after: http::retry_after_ms(headers).map(Duration::from_millis),
            },
        }
    }

    /// For an answer whose body couldn't be read: it broke off, or it is too long.
    pub(crate) fn from_body(
        outcome: Outcome,
        failure: impl FnOnce(Outcome) -> EngineFailure,
    ) -> Self {
        if outcome == Outcome::Unavailable {
            Self::lost(failure(outcome))
        } else {
            failure(outcome).into()
        }
    }

    /// Waits at least this long before the next question, if there is one.
    pub(crate) fn with_retry_after(mut self, hint: Option<Duration>) -> Self {
        if let (MissKind::Lost { retry_after }, Some(_)) = (&mut self.kind, hint) {
            *retry_after = hint;
        }
        self
    }
}

/// A refusal, or an answer that makes no sense: another question would get the same.
impl From<EngineFailure> for Miss {
    fn from(failure: EngineFailure) -> Self {
        Self {
            failure: Box::new(failure),
            kind: MissKind::Refused,
        }
    }
}

/// For a request that is sent only once.
impl From<Miss> for EngineFailure {
    fn from(miss: Miss) -> Self {
        *miss.failure
    }
}

/// Asks until there is a usable answer or a clear refusal. The pauses grow from
/// `interval` and are never shorter than the provider asks for.
///
/// There is no limit to how often it asks. Whoever runs the job knows how long it may
/// take and stops the whole attempt from outside.
pub(crate) async fn answer<R, Fut>(
    interval: Duration,
    limit: Duration,
    mut ask: impl FnMut() -> Fut,
) -> Result<R, EngineFailure>
where
    Fut: Future<Output = Result<R, Miss>>,
{
    let mut pause = interval;
    loop {
        let retry_after = match tokio::time::timeout(limit, ask()).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(Miss {
                kind: MissKind::Lost { retry_after },
                ..
            })) => retry_after,
            Ok(Err(miss)) => return Err(miss.into()),
            Err(_) => None,
        };
        tracing::debug!("no usable answer about a running provider job, asking again");
        tokio::time::sleep(pause.max(retry_after.unwrap_or_default())).await;
        pause = (pause * 2).min(LONGEST_PAUSE.max(interval));
    }
}

/// Asks about a job until the provider says that it is over. `read` gets each answer
/// and returns None while the work goes on. Some providers tell the state of the job
/// already when they accept it: that is `first`.
///
/// Once the job is over there is nothing left to stop, so its cancel is taken out of
/// the slot. In every other case it stays there for the caller.
pub(crate) async fn until_over<R, T, Fut>(
    interval: Duration,
    limit: Duration,
    cancel: Option<&CancelSlot>,
    first: Option<R>,
    mut ask: impl FnMut() -> Fut,
    mut read: impl FnMut(R) -> Result<Option<T>, Miss>,
) -> Result<T, EngineFailure>
where
    Fut: Future<Output = Result<R, Miss>>,
{
    let mut next = first;
    loop {
        let reply = match next.take() {
            Some(reply) => reply,
            None => answer(interval, limit, &mut ask).await?,
        };
        let news = read(reply);
        let is_over = match &news {
            Ok(result) => result.is_some(),
            Err(miss) => matches!(miss.kind, MissKind::Over),
        };
        if let (true, Some(slot)) = (is_over, cancel) {
            slot.take();
        }
        if let Some(result) = news? {
            return Ok(result);
        }
        tokio::time::sleep(interval).await;
    }
}

type Save = Box<dyn Fn(&str) -> Result<(), Refusal> + Send + Sync>;

/// Where the caller keeps an accepted job's reference, so that a later attempt can go
/// on asking about the job instead of starting, and paying for, a new one.
pub struct VendorJob {
    saved: Option<String>,
    save: Save,
}

impl VendorJob {
    /// `saved` is the reference that an earlier attempt gave to `save`. `save` is
    /// called at most once, while the attempt waits, so it must not take long.
    pub fn new(
        saved: Option<String>,
        save: impl Fn(&str) -> Result<(), Refusal> + Send + Sync + 'static,
    ) -> Self {
        Self {
            saved,
            save: Box::new(save),
        }
    }

    pub fn saved(&self) -> Option<&str> {
        self.saved.as_deref()
    }

    /// `reference` is JSON of at most 4 KiB with the provider's id and addresses of
    /// the job. It holds neither the key nor anything that was submitted.
    pub fn save(&self, reference: &str) -> Result<(), Refusal> {
        (self.save)(reference)
    }
}

/// All it takes to go on with an accepted job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Reference {
    /// The provider's name for the job, for our records. None if it isn't a plain id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) id: Option<String>,
    /// The address that says how far the job is.
    pub(crate) ask: String,
    /// The address of the result, if it isn't part of the answer to `ask`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) result: Option<String>,
    /// The address that stops the job, if the provider has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cancel: Option<String>,
}

impl Reference {
    pub(crate) fn new(id: impl Into<Option<String>>, ask: String) -> Self {
        Self {
            id: id.into(),
            ask,
            result: None,
            cancel: None,
        }
    }

    /// The job that an earlier attempt has saved. None if there is no such job and a
    /// new one has to be started. An unreadable reference is an error: starting again
    /// could pay for the same work twice.
    pub(crate) fn load(
        job: Option<&VendorJob>,
        credential: &EngineCredential,
    ) -> Result<Option<Self>, EngineFailure> {
        Self::load_checked(job, credential.expose(), |address| {
            http::https_url(address).is_some_and(|url| {
                url.host_str()
                    .is_some_and(|host| credential.allows_host(host))
            })
        })
    }

    /// Like `load`, for a provider whose addresses are checked in another way.
    pub(crate) fn load_checked(
        job: Option<&VendorJob>,
        key: &[u8],
        may_get_key: impl Fn(&str) -> bool,
    ) -> Result<Option<Self>, EngineFailure> {
        let Some(saved) = job.and_then(VendorJob::saved) else {
            return Ok(None);
        };
        let reference = Some(saved)
            .filter(|saved| saved.len() <= REFERENCE_BYTES)
            .and_then(|saved| serde_json::from_str::<Self>(saved).ok())
            .filter(|reference| {
                reference
                    .id
                    .as_deref()
                    .is_none_or(|id| common::safe_id(id, key).is_some())
            })
            .ok_or_else(unreadable)?;
        let addresses = [
            Some(&reference.ask),
            reference.result.as_ref(),
            reference.cancel.as_ref(),
        ];
        if !addresses
            .into_iter()
            .flatten()
            .all(|address| may_get_key(address))
        {
            return Err(EngineFailure::Passthrough(Failure::new(
                "credential_scope_mismatch".into(),
                RefusalClass::Permanent,
                "credential scope does not permit an address of the saved provider job".into(),
            )));
        }
        Ok(Some(reference))
    }

    /// Saves the job before the first question about it. The job goes on if that
    /// fails: it only can't be taken up again later.
    pub(crate) fn save(&self, job: Option<&VendorJob>, key: &[u8]) {
        let Some(job) = job.filter(|job| job.saved().is_none()) else {
            return;
        };
        let text = serde_json::to_string(self).expect("a reference is always valid JSON");
        let reason = if text.len() > REFERENCE_BYTES {
            "too_long".to_owned()
        } else if common::holds_key(&text, key) {
            "holds_key".to_owned()
        } else {
            match job.save(&text) {
                Ok(()) => return,
                Err(refusal) => refusal.code,
            }
        };
        tracing::warn!(
            reason,
            "the reference of an accepted provider job was not saved"
        );
    }
}

/// The failure for a saved job that nobody can go on with.
pub(crate) fn unreadable() -> EngineFailure {
    EngineFailure::Passthrough(Failure::new(
        "internal_error".into(),
        RefusalClass::Permanent,
        "the saved reference of the provider's job can't be read".into(),
    ))
}

#[cfg(test)]
pub(crate) mod tests;
