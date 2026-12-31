//! The money question of a job, asked again once the key that pays is known.

use super::sqlite::{db, storage};
use crate::{
    budget::{self, Approval, Budget, Hold, SpendCheck},
    clock::Clock,
    routing::other_key::{KeyRefusal, PayingKeyCheck},
    store::Store,
};
use async_trait::async_trait;
use cortexkit_role_media::errors::{Failure, Refusal};
use rusqlite::params;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

/// A job's money question is asked before routing chooses the key that pays. The
/// owner can check the limits of a key only if the question names it.
#[async_trait]
pub trait KeyCheck: Send + Sync {
    /// Asks about the key that routing has chosen, unless the question named it
    /// already. Every attempt calls this after its admission and before the key is
    /// read. An error ends the job, and nothing may be sent then.
    ///
    /// Returns whether the owner has allowed this spend now. The attempt then has
    /// to say when it sends the job, as for a job that was allowed when submitted.
    async fn check_paying_key_until(
        &self,
        credential_id: &str,
        until: Instant,
    ) -> Result<bool, KeyRefusal<Failure>>;

    async fn check_until(&self, credential_id: &str, until: Instant) -> Result<bool, Failure> {
        self.check_paying_key_until(credential_id, until)
            .await
            .map_err(|refusal| refusal.error)
    }

    /// Asks with the ordinary spend check's deadline when no admission ends sooner.
    async fn check(&self, credential_id: &str) -> Result<bool, Failure> {
        self.check_until(
            credential_id,
            Instant::now() + cortexkit_role_budget::NEW_SPEND_CHECK_WAIT,
        )
        .await
    }
}

#[async_trait]
impl PayingKeyCheck for Arc<dyn KeyCheck + '_> {
    type Allowed = bool;
    type Error = Failure;

    fn durable_refusal(error: &Failure) -> Option<Failure> {
        Some(error.clone())
    }

    async fn paying_key_check(
        &mut self,
        credential_id: &str,
        until: Instant,
    ) -> Result<bool, KeyRefusal<Failure>> {
        self.check_paying_key_until(credential_id, until).await
    }
}

/// The check of a job that has a question of its own. A media task asks once for all
/// of its jobs, so those bring the check of their task.
pub(super) struct JobKeyCheck {
    pub(super) budget: Budget,
    pub(super) store: Arc<Mutex<Store>>,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) job_id: String,
    pub(super) question: SpendCheck,
}

#[async_trait]
impl KeyCheck for JobKeyCheck {
    async fn check_paying_key_until(
        &self,
        credential_id: &str,
        until: Instant,
    ) -> Result<bool, KeyRefusal<Failure>> {
        let Some(question) = self.question.for_key(credential_id) else {
            return Ok(false);
        };
        let until = until.min(Instant::now() + cortexkit_role_budget::NEW_SPEND_CHECK_WAIT);
        let terminal = |error| KeyRefusal::terminal(store_failure(error));
        let hold = self.current_hold().map_err(terminal)?;
        let expected_owner = hold.as_ref().map(|hold| hold.owner.as_str());
        match self
            .budget
            .check_until_for(question, false, expected_owner, until)
            .await
        {
            Ok(Approval::Allowed(paying_hold)) => {
                self.save(paying_hold, hold.as_ref()).map_err(terminal)?;
                Ok(true)
            }
            // Without an answer the job goes on, as when it was submitted.
            Ok(Approval::Unavailable | Approval::Unsupported) => Ok(false),
            Err(limit) => Err(KeyRefusal {
                own_limit: limit.is_own_key_limit(credential_id),
                error: budget::unstarted_failure(&limit, self.clock.now_ms()),
            }),
        }
    }
}

impl JobKeyCheck {
    fn current_hold(&self) -> Result<Option<Hold>, Refusal> {
        // An earlier attempt may have first obtained the hold when it checked its key.
        self.store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .query_row(
                "SELECT budget_hold_id FROM jobs WHERE id=?1",
                [&self.job_id],
                |row| Ok(row.get::<_, Option<String>>(0)?.map(Hold::from_stored)),
            )
            .map_err(db)
    }

    /// The first answer may have brought no hold, or there was none at all. The row
    /// gets what this one says, because usage and the release are matched by it.
    fn save(&self, hold: Option<Hold>, inherited: Option<&Hold>) -> Result<(), Refusal> {
        let stored = hold.as_ref().map(Hold::to_stored);
        // A verdict can repeat the hold that the row already owned. If the job
        // ended while the verdict was out, its terminal path still owns that
        // release; only a newly allocated hold needs a reservation here.
        let reservation = self.budget.reservation(
            hold.filter(|hold| Some(hold) != inherited),
            budget::ReleaseUse::NothingSent,
        );
        let changed = self
            .store
            .lock()
            .map_err(|_| storage())?
            .connection()
            .execute(
                "UPDATE jobs SET budget_request_id=?2,budget_hold_id=ifnull(?3,budget_hold_id)
                 WHERE id=?1 AND status IN ('queued','running')",
                params![self.job_id, self.question.request_id, stored],
            )
            .map_err(db)?;
        // A job that has ended meanwhile releases no hold any more, so this one is
        // released here, by being dropped.
        if changed != 0 {
            reservation.commit();
        }
        Ok(())
    }
}

fn store_failure(error: Refusal) -> Failure {
    let mut failure = Failure::new(error.code, error.detail.class, error.message);
    if let Some(reason) = error
        .detail
        .members
        .get("reason")
        .and_then(serde_json::Value::as_str)
    {
        failure = failure.with_detail([("reason".into(), reason.into())].into());
    }
    failure
}
