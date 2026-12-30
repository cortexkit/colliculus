use super::sqlite::{db, storage};
use crate::{
    budget::{self, Budget, CheckRefusal, LiveHold, OwnedId, SpendCheck},
    clock::Clock,
    store::Store,
};
use cortexkit_role_media::{errors::Refusal, jobs::SubmitRequest};
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::Mutex;
use tokio::time::Instant;

const MAX_AGE_MS: u64 = 24 * 60 * 60 * 1000;

/// What makes a question the same one when it is asked again. It holds what the person
/// approves on the card, and nothing that a later attempt has to renew: above all not
/// the routing decision, which is good for ten minutes only.
pub struct PendingKey<'a> {
    operation: &'static str,
    principal: &'a str,
    client_job_id: &'a str,
    digest: [u8; 32],
}

/// A question whose approval card may still be open.
pub(super) struct PendingBudget {
    pub(super) job_id: Option<String>,
    pub(super) request: OwnedId,
    est_cost_nanos: Option<i64>,
}

impl PendingBudget {
    /// The estimate to repeat the question with. The Spending Tracker refuses a
    /// repeat whose estimate was added, removed or changed, and the approval
    /// could then never be used. So the first question's estimate is used again,
    /// whatever the price is now.
    ///
    /// A negative value marks a row written by a build that didn't record the
    /// estimate. Those builds always sent one, and sent 0 when they knew no
    /// price. The same calculation gives the same number unless the price has
    /// changed since, which can't be told from the row.
    pub(super) fn first_estimate(&self, current: Option<u64>) -> Option<u64> {
        self.est_cost_nanos
            .map(|nanos| u64::try_from(nanos).unwrap_or(current.unwrap_or(0)))
    }
}

impl<'a> PendingKey<'a> {
    pub(super) fn job(principal: &'a str, request: &'a SubmitRequest) -> Result<Self, Refusal> {
        Self::new(
            "media.submit",
            principal,
            &request.client_job_id,
            &(&request.kind, &request.model, &request.input),
        )
    }

    /// An app starts each attempt at a call or a dictation under a new id, so nothing
    /// ties an approval to one of them. It belongs to the next attempt of this caller
    /// with this agent and model.
    pub fn live(
        operation: &'static str,
        principal: &'a str,
        agent_id: Option<&str>,
        model: &str,
    ) -> Result<Self, Refusal> {
        Self::new(operation, principal, "", &(agent_id, model))
    }

    fn new(
        operation: &'static str,
        principal: &'a str,
        client_job_id: &'a str,
        approved: &impl Serialize,
    ) -> Result<Self, Refusal> {
        let shape = serde_json::to_vec(approved).map_err(|_| storage())?;
        Ok(Self {
            operation,
            principal,
            client_job_id,
            digest: Sha256::digest(shape).into(),
        })
    }

    pub(super) fn load(&self, store: &Store) -> Result<Option<PendingBudget>, Refusal> {
        store
            .connection()
            .query_row(
                "SELECT job_id,budget_request_id,est_cost_nanos FROM jobs_pending_budget
             WHERE operation=?1 AND principal=?2 AND client_job_id=?3 AND digest=?4",
                params![
                    self.operation,
                    self.principal,
                    self.client_job_id,
                    self.digest.as_slice()
                ],
                |row| {
                    Ok(PendingBudget {
                        job_id: row.get(0)?,
                        request: OwnedId::from_stored(row.get(1)?),
                        est_cost_nanos: row.get(2)?,
                    })
                },
            )
            .optional()
            .map_err(db)
    }

    pub(super) fn remember(
        &self,
        store: &Store,
        job_id: Option<&str>,
        request: OwnedId,
        estimate: Option<u64>,
        now: u64,
    ) -> Result<(), Refusal> {
        store
            .connection()
            .execute(
                // On a repeat this changes only a row that had no recorded
                // estimate: the card is open, so the owner took this one.
                "INSERT INTO jobs_pending_budget
             (operation,principal,client_job_id,digest,job_id,budget_request_id,expires_at_ms,est_cost_nanos)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT DO UPDATE SET est_cost_nanos=excluded.est_cost_nanos",
                params![
                    self.operation,
                    self.principal,
                    self.client_job_id,
                    self.digest.as_slice(),
                    job_id,
                    request.to_stored(),
                    i64::try_from(now.saturating_add(MAX_AGE_MS)).map_err(|_| storage())?,
                    estimate.map(i64::try_from).transpose().map_err(|_| storage())?
                ],
            )
            .map_err(db)?;
        Ok(())
    }

    pub(super) fn forget(&self, store: &Store) -> Result<(), Refusal> {
        store.connection().execute(
            "DELETE FROM jobs_pending_budget WHERE operation=?1 AND principal=?2 AND client_job_id=?3 AND digest=?4",
            params![self.operation, self.principal, self.client_job_id, self.digest.as_slice()],
        ).map_err(db)?;
        Ok(())
    }

    pub async fn start_live(
        &self,
        store: &Mutex<Store>,
        clock: &dyn Clock,
        budget: &Budget,
        request: SpendCheck,
        until: Instant,
    ) -> Result<LiveHold, Refusal> {
        // Only requests that could share this approval wait for each other.
        // The spend check keeps the same deadline even while taking its turn.
        let turn = budget.serialize(format!(
            "live:{}:{}:{:?}",
            self.operation, self.principal, self.digest
        ));
        let _turn = tokio::time::timeout_at(until, turn).await.map_err(|_| {
            budget::refusal(&budget::CheckRefusal::Unavailable(None), clock.now_ms())
        })?;
        let mut retained = {
            let store = store.lock().map_err(|_| storage())?;
            expire(&store, clock.now_ms())?;
            self.load(&store)?
        };
        loop {
            let mut asked = request.clone();
            let approval_owner = retained.as_ref().map(|pending| {
                asked.estimate = pending.first_estimate(request.estimate);
                asked.request_id.clone_from(&pending.request.id);
                pending.request.owner.as_str()
            });
            let (id, estimate) = (asked.request_id.clone(), asked.estimate);
            let verdict = LiveHold::start_until(budget, asked, approval_owner, until).await;
            let store = store.lock().map_err(|_| storage())?;
            let now = clock.now_ms();
            match &verdict {
                Err(CheckRefusal::OtherOwner) if retained.take().is_some() => {
                    // This attempt can start over, but the old approval cannot follow it.
                    self.forget(&store)?;
                    continue;
                }
                Err(CheckRefusal::Pending { owner, .. }) => {
                    let request = OwnedId {
                        owner: owner.clone(),
                        id,
                    };
                    self.remember(&store, None, request, estimate, now)?;
                }
                Err(CheckRefusal::CardUnanswered(_) | CheckRefusal::SpendingUnsettled) => {}
                _ if retained.is_some() => self.forget(&store)?,
                _ => {}
            }
            return verdict
                .map(|hold| hold.with_minute_estimate(request.estimate))
                .map_err(|limit| budget::refusal(&limit, now));
        }
    }
}

pub(super) fn expire(store: &Store, now: u64) -> Result<(), Refusal> {
    store
        .connection()
        .execute(
            "DELETE FROM jobs_pending_budget WHERE expires_at_ms<=?1",
            [i64::try_from(now).map_err(|_| storage())?],
        )
        .map_err(db)?;
    Ok(())
}

pub(super) fn forget_job(connection: &rusqlite::Connection, job_id: &str) -> Result<(), Refusal> {
    connection
        .execute("DELETE FROM jobs_pending_budget WHERE job_id=?1", [job_id])
        .map_err(db)?;
    Ok(())
}

pub(super) fn next_expiry(store: &Store) -> Result<Option<u64>, Refusal> {
    store
        .connection()
        .query_row(
            "SELECT min(expires_at_ms) FROM jobs_pending_budget",
            [],
            |row| crate::store::read_optional_u64(row, 0),
        )
        .map_err(db)
}
