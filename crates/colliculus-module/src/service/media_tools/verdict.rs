use std::time::Duration;

use colliculus_core::budget::{Hold, LimitVerdict, Unanswered};
use cortexkit_role_budget::{RefuseReason, Scope, SpendLimit, Verdict, VerdictReply};

use super::{
    admission::MediaTools,
    codes::Code,
    store::{Status, Task},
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
    Unknown,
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
            Err(_) => return Self::Unknown,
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
            // Approval timers already repeat this question. Preserve any open card.
            Verdict::Wait { .. } => Self::Unknown,
            _ => Self::Unknown,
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
    if let Answer::Allow(hold, expires_at_ms) = answer {
        let action = tools.actions.lock().await;
        let now = tools.clock.now_ms();
        let Some(mut current) = tools.tasks.get(&task.id)? else {
            return Ok(());
        };
        if current.status == Status::WaitingApproval && !expired(&current, now) {
            current.status = Status::Running;
            current.run.started_at_ms = Some(now);
            current.hold_id = hold;
            current.run.hold_expires_at_ms = expires_at_ms;
            let had_card = current.card_id.take().is_some();
            current.approval_owner = None;
            current.next_reask_at_ms = None;
            tools.save_task(&mut current)?;
            drop(action);
            if had_card {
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
    match answer {
        Answer::Wait { card, .. } if task.card_id != card => {
            task.card_id = card;
            if tools.tasks.save(task)? {
                tools.progress(task, "Waiting for media approval.").await;
            }
        }
        Answer::Fail(code) => {
            task.end(Status::Failed, Some(code), now);
            tools.tasks.save(task)?;
        }
        Answer::Allow(..) | Answer::Wait { .. } | Answer::Unknown => {}
    }
    Ok(())
}
