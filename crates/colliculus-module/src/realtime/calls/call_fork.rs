//! The fork of its agent's head session that a live call asks its quick
//! questions of. A fork knows only what the agent knew when it was prepared, and
//! the runner ends one that is idle too long, so a call replaces its fork as it
//! goes on: when the runner no longer has it, when the agent has finished a turn
//! since, and when the agent's head has moved to another session or runner.

use super::{
    front::{Fork, Head},
    *,
};
use crate::peers::{bus::wakes::Wake, runner::RunnerError, PeerError};
use colliculus_core::context::HeadSession;
use cortexkit_role_llm_runner::{
    errors::{FORK_ACCOUNT_HELD, FORK_BASE_UNAVAILABLE, FORK_BUSY, FORK_ENDED, UNKNOWN_FORK},
    fork_answer::{ForkAccountHeldDetail, ForkAskReply, ForkAskRequest},
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Weak,
};
use tokio::time::Instant;

/// How long a question waits for a newer fork before it goes to the one that is
/// there, and never more than a third of its time, so an answer still fits.
const PREPARE_WAIT: Duration = Duration::from_secs(5);
/// How often one question is sent when its replies are lost.
const ASK_ATTEMPTS: usize = 3;
/// The pause before a question is repeated. An answer that is still being
/// written shows as `fork_busy`.
const ASK_AGAIN: Duration = Duration::from_secs(1);

/// Whether a head session has finished a turn since a fork of it was prepared.
pub(super) struct Turns {
    target: HeadSession,
    ended: AtomicBool,
}

impl Turns {
    pub(super) fn new(target: HeadSession) -> Self {
        Self {
            target,
            ended: AtomicBool::new(false),
        }
    }
}

pub(super) struct CallFork {
    record_id: String,
    call_id: String,
    pub(super) agent: String,
    current: Mutex<Fork>,
    /// Where hand-offs go: the session of the newest fork, or the one that a
    /// refused hand-off found the agent in.
    head: Mutex<Head>,
    /// Held by a question from its first check of the fork until its answer.
    asking: tokio::sync::Mutex<()>,
    /// The newest attempt to replace the fork, with its outcome once it has one.
    /// It goes on when the question stops waiting for it.
    replacing: Mutex<Option<watch::Receiver<Option<bool>>>>,
}

impl CallFork {
    pub(super) fn new(record_id: &str, call_id: &str, fork: Fork) -> Self {
        Self {
            record_id: record_id.to_owned(),
            call_id: call_id.to_owned(),
            agent: fork.head.agent.clone(),
            head: Mutex::new(fork.head.clone()),
            current: Mutex::new(fork),
            asking: tokio::sync::Mutex::new(()),
            replacing: Mutex::default(),
        }
    }

    pub(super) fn current(&self) -> Fork {
        self.current.lock().unwrap().clone()
    }

    pub(super) fn head(&self) -> Head {
        self.head.lock().unwrap().clone()
    }

    /// Asks one question, after the ones already waiting. `request` makes it for
    /// the fork it goes to, always with the same ask id. The caller stops it at
    /// `deadline`. `None` when nobody could answer.
    pub(super) async fn ask(
        self: &Arc<Self>,
        service: &Arc<Calls>,
        deadline: Instant,
        request: impl Fn(&Fork) -> ForkAskRequest,
    ) -> Option<ForkAskReply> {
        let _asking = self.asking.lock().await;
        self.renew(service, deadline).await;
        let mut replaced = false;
        loop {
            let fork = self.current();
            let error = match ask_until_answered(&fork, request(&fork), deadline).await {
                Ok(reply) => return Some(reply),
                Err(error) => error,
            };
            let reason = gone(&error).filter(|_| !replaced)?;
            replaced = true;
            if !self.replace(service, &fork, reason, None).await {
                return None;
            }
        }
    }

    /// Replaces a fork that is older than the agent's newest turn or belongs to a
    /// session the agent has left. Whatever goes wrong, the fork that is there
    /// stays and answers.
    async fn renew(self: &Arc<Self>, service: &Arc<Calls>, deadline: Instant) {
        let fork = self.current();
        let renewed = async {
            let Ok(target) = service.locate_head(&self.agent).await else {
                return;
            };
            let reason = if target != fork.head.target {
                "head_moved"
            } else if fork.turns.ended.load(Ordering::Acquire) {
                "turn_ended"
            } else {
                return;
            };
            self.replace(service, &fork, reason, Some(target)).await;
        };
        let third = deadline.saturating_duration_since(Instant::now()) / 3;
        let _ = tokio::time::timeout(PREPARE_WAIT.min(third), renewed).await;
    }

    /// Whether another fork than `old` is there now. The work outlives this wait,
    /// so a fork the runner prepared late is still recorded, used and ended; a
    /// question that needs one meanwhile joins it instead of preparing another.
    async fn replace(
        self: &Arc<Self>,
        service: &Arc<Calls>,
        old: &Fork,
        reason: &'static str,
        target: Option<HeadSession>,
    ) -> bool {
        let mut outcome = {
            let mut replacing = self.replacing.lock().unwrap();
            if self.current().record() != old.record() {
                return true;
            }
            match replacing.as_ref() {
                Some(running) if running.borrow().is_none() && running.has_changed().is_ok() => {
                    running.clone()
                }
                _ => {
                    let (done, outcome) = watch::channel(None);
                    *replacing = Some(outcome.clone());
                    let (fork, owner) = (self.clone(), service.clone());
                    service.spawn(async move {
                        let replaced = fork.prepare_next(&owner, reason, target).await;
                        done.send_replace(Some(replaced));
                    });
                    outcome
                }
            }
        };
        let replaced = outcome.wait_for(Option::is_some).await;
        replaced.is_ok_and(|replaced| *replaced == Some(true))
    }

    async fn prepare_next(
        self: &Arc<Self>,
        service: &Arc<Calls>,
        reason: &'static str,
        target: Option<HeadSession>,
    ) -> bool {
        let prepared = match target {
            Some(target) => service.prepare_fork_at(&self.agent, target).await,
            None => service.prepare_fork(&self.agent).await,
        };
        let failed = |error: &Refusal| {
            let reason = error.detail.members.get("reason");
            tracing::warn!(
                call_id = self.call_id,
                agent_id = self.agent,
                code = reason
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(&error.code),
                "voice fork not replaced"
            );
        };
        let next = match prepared {
            Ok(next) => next,
            Err(error) => {
                failed(&error);
                return false;
            }
        };
        // On the record before anyone asks it, so the end of the call and a
        // restart end it. The record of a call that has ended takes no more.
        let added = service
            .store
            .add_fork(&self.record_id, next.record(), service.now());
        if let Err(error) = added {
            failed(&error);
            service.end_fork(Some(next)).await;
            return false;
        }
        let old = std::mem::replace(&mut *self.current.lock().unwrap(), next.clone());
        tracing::info!(
            call_id = self.call_id,
            agent_id = self.agent,
            old_fork_id = old.id,
            fork_id = next.id,
            reason,
            "voice fork replaced"
        );
        *self.head.lock().unwrap() = next.head;
        self.retire(service, old);
        true
    }

    /// Ends a fork that was replaced, once no question uses it any more. If that
    /// fails it stays on the record, and the call's end tries again.
    fn retire(self: &Arc<Self>, service: &Arc<Calls>, old: Fork) {
        let (fork, owner) = (self.clone(), service.clone());
        service.spawn(async move {
            drop(fork.asking.lock().await);
            let old = old.record();
            if owner.end_recorded_fork(&old).await {
                // The call's end repeats what could not be written here.
                let _ = owner.store.remove_fork(&fork.record_id, &old, owner.now());
            }
        });
    }

    /// Whether the agent's head is no longer `from`. Hand-offs then go to the new
    /// one.
    pub(super) async fn follow_head(&self, service: &Calls, from: &HeadSession) -> bool {
        if self.head().target != *from {
            return true;
        }
        let head = match service.locate_head(&self.agent).await {
            Ok(target) if target != *from => service.describe_head(&self.agent, target).await,
            _ => return false,
        };
        head.map(|head| *self.head.lock().unwrap() = head).is_ok()
    }
}

/// The refusals after which this fork answers no new question. The runner
/// contract gives an ask no others that a new fork would cure.
fn gone(error: &RunnerError) -> Option<&'static str> {
    let code = error.refusal_code()?;
    [FORK_ENDED, UNKNOWN_FORK, FORK_BASE_UNAVAILABLE]
        .into_iter()
        .find(|gone| *gone == code)
}

fn held_retry_at(error: &RunnerError, deadline: Instant) -> Option<Instant> {
    let RunnerError::Peer(PeerError::Refused(body)) = error else {
        return None;
    };
    let detail: ForkAccountHeldDetail = serde_json::from_value(body.get("detail")?.clone()).ok()?;
    let delay = detail
        .retry_after_secs
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        .or_else(|| detail.retry_after_s.map(Duration::from_secs))?;
    Instant::now()
        .checked_add(delay)
        .filter(|at| *at < deadline)
}

/// Sends the question until the runner answers or refuses it. The runner answers
/// a repeat of an ask id from its record, so a lost reply is asked for again with
/// the very same request; another one under that id would be refused.
async fn ask_until_answered(
    fork: &Fork,
    request: ForkAskRequest,
    deadline: Instant,
) -> Result<ForkAskReply, RunnerError> {
    let now = Instant::now();
    // A reply can be lost without an error. The first wait leaves enough of the
    // question's time to fetch the answer after that.
    let mut patience = now + deadline.saturating_duration_since(now) * 2 / 3;
    let mut lost = 0;
    loop {
        let reply = tokio::time::timeout_at(patience, fork.head.runner.fork_ask(request.clone()))
            .await
            .unwrap_or(Err(RunnerError::Timeout));
        match reply {
            Err(error) if error.refusal_code() == Some(FORK_BUSY) => {}
            Err(error) if error.refusal_code() == Some(FORK_ACCOUNT_HELD) => {
                // A hold reaches no model. Keep the same ask, but only when
                // there is a known time to try again within the call's wait.
                let Some(at) = held_retry_at(&error, deadline) else {
                    return Err(error);
                };
                patience = deadline;
                tokio::time::sleep_until(at).await;
                continue;
            }
            Ok(_) | Err(RunnerError::Peer(PeerError::Refused(_))) => return reply,
            Err(_) => {
                lost += 1;
                if lost == ASK_ATTEMPTS {
                    return reply;
                }
            }
        }
        patience = deadline;
        tokio::time::sleep(ASK_AGAIN).await;
    }
}

impl Calls {
    /// Notes finished turns of `target` from now on, for as long as the returned
    /// value is kept.
    pub(super) fn watch_turns(&self, target: &HeadSession) -> Arc<Turns> {
        let turns = Arc::new(Turns::new(target.clone()));
        let mut watched = self.fork_turns.lock().unwrap();
        watched.retain(|turns| turns.strong_count() > 0);
        watched.push(Arc::downgrade(&turns));
        turns
    }

    /// Marks the forks that know less than their agent does after `wake`. The
    /// next question replaces such a fork; until one comes, nothing is prepared.
    pub(super) fn note_turn(&self, wake: &Wake) {
        if !matches!(wake, Wake::Turn(_)) {
            return;
        }
        let watched = self.fork_turns.lock().unwrap();
        for turns in watched.iter().filter_map(Weak::upgrade) {
            // A finished turn names its session, not the agent.
            if wake.matches("", &turns.target) {
                turns.ended.store(true, Ordering::Release);
            }
        }
    }
}
