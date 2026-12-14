use std::time::Duration;

use colliculus_core::budget::Unanswered;
use cortexkit_role_budget::Verdict;

use super::{
    admission::MediaTools,
    codes::Code,
    store::{Status, Task},
};

pub(super) const REASK_INTERVAL: Duration = Duration::from_secs(30);
pub(super) const APPROVAL_MAX_MS: u64 = 24 * 60 * 60 * 1000;

pub(super) enum Answer {
    Allow(Option<String>),
    Wait(String),
    Fail(Code),
    Unknown,
}

impl From<Result<Verdict, Unanswered>> for Answer {
    fn from(result: Result<Verdict, Unanswered>) -> Self {
        match result {
            Ok(Verdict::Allow { hold_id, .. }) => Self::Allow(hold_id),
            Ok(Verdict::Ask { card_id, .. } | Verdict::Pending { card_id, .. }) => {
                Self::Wait(card_id)
            }
            Ok(Verdict::Refuse { .. }) => Self::Fail(Code::SpendLimitReached),
            Ok(Verdict::Declined { .. }) => Self::Fail(Code::Declined),
            _ => Self::Unknown,
        }
    }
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
    let now = tools.clock.now_ms();
    if expired(task, now) {
        task.end(Status::Failed, Some(Code::ApprovalExpired), now);
        let saved = tools.tasks.save(task);
        if let Answer::Allow(hold) = answer {
            tools.budget.release(hold).await;
        }
        saved?;
        return Ok(());
    }
    match answer {
        Answer::Allow(hold) => {
            // Save the hold with the running status. If cancellation already won, release the hold.
            task.status = Status::Running;
            task.hold_id.clone_from(&hold);
            task.card_id = None;
            task.next_reask_at_ms = None;
            let saved = tools.tasks.save(task);
            if !matches!(saved, Ok(true)) {
                tools.budget.release(hold).await;
            }
            saved?;
        }
        Answer::Wait(card) if task.card_id.as_ref() != Some(&card) => {
            task.card_id = Some(card);
            if tools.tasks.save(task)? {
                tools.progress(task, "Waiting for media approval.").await;
            }
        }
        Answer::Fail(code) => {
            task.end(Status::Failed, Some(code), now);
            tools.tasks.save(task)?;
        }
        Answer::Wait(_) | Answer::Unknown => {}
    }
    Ok(())
}
