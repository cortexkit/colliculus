use std::time::Duration;

use colliculus_core::budget::{Hold, LimitVerdict, Unanswered};
use cortexkit_role_budget::{RefuseReason, Scope, SpendLimit, Verdict, VerdictReply};

use super::{
    admission::MediaTools,
    codes::Code,
    store::{Status, Task, TrackerWait},
};

pub(super) const REASK_INTERVAL: Duration = Duration::from_secs(30);
const FIRST_REASK_DELAY: Duration = Duration::from_secs(5);
pub(super) const APPROVAL_MAX_MS: u64 = 24 * 60 * 60 * 1000;

pub(super) enum Answer {
    /// With the spending hold and the time when it runs out.
    Allow(Option<Hold>, Option<u64>),
    Wait {
        card: Option<String>,
        owner: String,
    },
    Fail(Code),
    Deferred(Deferred),
}

pub(super) enum Deferred {
    Readable,
    Silent,
    SwitchedOff,
}

impl Deferred {
    fn tracker_wait(self, previous: Option<TrackerWait>) -> Option<TrackerWait> {
        use TrackerWait::{FirstSilence, OffThenSilent, Silent, SwitchedOff};
        match self {
            Self::Readable => None,
            Self::SwitchedOff => Some(SwitchedOff),
            Self::Silent => Some(match previous {
                None => FirstSilence,
                // Keep the switched-off notice until a second silent reask
                // confirms that this is more than a short restart.
                Some(SwitchedOff) => OffThenSilent,
                Some(FirstSilence | OffThenSilent | Silent) => Silent,
            }),
        }
    }
}

impl From<Result<LimitVerdict<VerdictReply>, Unanswered>> for Answer {
    fn from(result: Result<LimitVerdict<VerdictReply>, Unanswered>) -> Self {
        let (reply, owner) = match result {
            Ok(answer) => (answer.reply, answer.owner),
            // Without Spending Tracker nothing limits spending, and nobody could
            // ever approve an order that waits for it.
            Err(Unanswered::NotInstalled) => return Self::Allow(None, None),
            Err(Unanswered::OtherOwner) => return Self::Fail(Code::SpendCheckUnavailable),
            Err(Unanswered::SpendingUnsettled) => return Self::Fail(Code::SpendingUnsettled),
            Err(Unanswered::Disabled) => return Self::Deferred(Deferred::SwitchedOff),
            Err(_) => return Self::Deferred(Deferred::Silent),
        };
        match reply.verdict {
            Verdict::Allow {
                hold_id,
                hold_expires_at_ms,
                ..
            } => Self::Allow(hold_id.map(|id| Hold { owner, id }), hold_expires_at_ms),
            Verdict::Ask { .. } | Verdict::Pending { .. } => Self::Wait {
                card: reply.approval.map(|card| card.elicitation_id),
                owner,
            },
            Verdict::Refuse { limit } => Self::Fail(refused(&limit)),
            Verdict::Declined { .. } => Self::Fail(Code::Declined),
            // A readable verdict can leave the task waiting. Its timer already
            // repeats the question, and any open card stays linked.
            _ => Self::Deferred(Deferred::Readable),
        }
    }
}

/// "Limit reached" is said only if it is true. The owner also refuses when it can't
/// tell how much was spent.
fn refused(limit: &SpendLimit) -> Code {
    match limit.effective_reason() {
        RefuseReason::LimitReached if limit.scope == Scope::SignIn => Code::KeyLimitReached,
        RefuseReason::LimitReached => Code::SpendLimitReached,
        RefuseReason::TotalsUnsynced => Code::SpendUnsynced,
        _ => Code::SpendRefused,
    }
}

pub(super) fn first_reask(now: u64) -> u64 {
    now.saturating_add(FIRST_REASK_DELAY.as_millis() as u64)
}

pub(super) fn next_reask(now: u64) -> u64 {
    now.saturating_add(REASK_INTERVAL.as_millis() as u64)
}

fn expiry(task: &Task) -> u64 {
    task.visible_at_ms
        .unwrap_or_default()
        .saturating_add(APPROVAL_MAX_MS)
}

pub(super) fn due(task: &Task) -> u64 {
    task.next_reask_at_ms.unwrap_or_default().min(expiry(task))
}

pub(super) fn expired(task: &Task, now: u64) -> bool {
    now >= expiry(task)
}

pub(super) async fn apply(tools: &MediaTools, task: &mut Task, answer: Answer) -> Result<(), Code> {
    let action = tools.gates.lock(&task.id).await;
    if let Answer::Allow(hold, expires_at_ms) = answer {
        let now = tools.clock.now_ms();
        let Some(mut current) = tools.tasks.get(&task.id)? else {
            return Ok(());
        };
        if current.status == Status::WaitingApproval && !expired(&current, now) {
            let needs_progress = current.card_id.is_some() || current.tracker_delay().is_some();
            current.status = Status::Running;
            current.run.started_at_ms = Some(now);
            current.hold_id = hold;
            current.run.hold_expires_at_ms = expires_at_ms;
            current.card_id = None;
            current.approval_owner = None;
            current.tracker_wait = None;
            current.next_reask_at_ms = None;
            tools.save_task(&mut current)?;
            drop(action);
            if needs_progress {
                // The awaited-work item keeps its card until a progress without one, and
                // the apps link the item to the card until then.
                let text = if current.hold_id.is_some() {
                    "Approved. Making it now."
                } else {
                    "Making it now."
                };
                tools.progress(&current, text).await;
            }
            return Ok(());
        }
        if current.status == Status::WaitingApproval {
            current.end(Status::Failed, Some(Code::ApprovalExpired), now);
        }
        if let Some(hold) = hold {
            // A cancellation can win while an allowance is in flight. Keep
            // the returned hold on the terminal row until release is acknowledged.
            current.hold_id = Some(hold);
            current.release_sent = false;
            current.settled_at_ms = None;
            tools.save_task(&mut current)?;
            tools.release_hold(&mut current).await?;
            current.settle(now);
        }
        return tools.save_task(&mut current);
    }
    let now = tools.clock.now_ms();
    if expired(task, now) {
        task.end(Status::Failed, Some(Code::ApprovalExpired), now);
        tools.tasks.save(task)?;
        return Ok(());
    }
    let previous = task.tracker_wait;
    let old_delay = task.tracker_delay();
    let mut card_changed = false;
    match answer {
        Answer::Wait { card, .. } => {
            card_changed = task.card_id != card;
            task.card_id = card;
            task.tracker_wait = None;
        }
        Answer::Deferred(reason) => task.tracker_wait = reason.tracker_wait(previous),
        Answer::Fail(code) => {
            task.end(Status::Failed, Some(code), now);
            tools.tasks.save(task)?;
            return Ok(());
        }
        Answer::Allow(..) => unreachable!("allowances are applied above"),
    }
    let delay = task.tracker_delay();
    if (card_changed || previous != task.tracker_wait)
        && tools.tasks.save(task)?
        && (card_changed || old_delay != delay)
    {
        let text = delay.map_or("Waiting for media approval.", |delay| delay.message());
        drop(action);
        tools.progress(task, text).await;
    }
    Ok(())
}
