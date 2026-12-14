use super::sqlite::{db, storage};
use crate::{
    budget::{self, Attribution, Budget, LiveHold},
    clock::Clock,
    store::Store,
};
use cortexkit_role_budget::VerdictRequest;
use cortexkit_role_media::errors::Refusal;
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const MAX_AGE_MS: u64 = 24 * 60 * 60 * 1000;

pub struct PendingKey<'a> {
    operation: &'static str,
    principal: &'a str,
    client_job_id: &'a str,
    digest: [u8; 32],
}

impl<'a> PendingKey<'a> {
    pub fn new(
        operation: &'static str,
        principal: &'a str,
        caller_id: &'a str,
        request: &impl Serialize,
        scope: &Attribution,
    ) -> Result<Self, Refusal> {
        let shape = serde_json::to_vec(&(request, &scope.agent_id, &scope.project_id))
            .map_err(|_| storage())?;
        Ok(Self {
            operation,
            principal,
            client_job_id: caller_id,
            digest: Sha256::digest(shape).into(),
        })
    }

    pub(super) fn load(&self, store: &Store) -> Result<Option<(Option<String>, String)>, Refusal> {
        store
            .connection()
            .query_row(
                "SELECT job_id,budget_request_id FROM jobs_pending_budget
             WHERE operation=?1 AND principal=?2 AND client_job_id=?3 AND digest=?4",
                params![
                    self.operation,
                    self.principal,
                    self.client_job_id,
                    self.digest.as_slice()
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(db)
    }

    pub(super) fn remember(
        &self,
        store: &Store,
        job_id: Option<&str>,
        budget_id: &str,
        now: u64,
    ) -> Result<(), Refusal> {
        store
            .connection()
            .execute(
                "INSERT OR IGNORE INTO jobs_pending_budget
             (operation,principal,client_job_id,digest,job_id,budget_request_id,expires_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    self.operation,
                    self.principal,
                    self.client_job_id,
                    self.digest.as_slice(),
                    job_id,
                    budget_id,
                    i64::try_from(now.saturating_add(MAX_AGE_MS)).map_err(|_| storage())?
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
        mut request: VerdictRequest,
    ) -> Result<LiveHold, Refusal> {
        let retained = {
            let store = store.lock().map_err(|_| storage())?;
            expire(&store, clock.now_ms())?;
            self.load(&store)?
        };
        let had_pending = retained.is_some();
        if let Some((_, id)) = retained {
            request.request_id = id;
        }
        let id = request.request_id.clone();
        let verdict = LiveHold::start(budget, request).await;
        let store = store.lock().map_err(|_| storage())?;
        let now = clock.now_ms();
        if matches!(&verdict, Err(budget::CheckRefusal::Limit(limit)) if limit.card_id.is_some()) {
            self.remember(&store, None, &id, now)?;
        } else if had_pending {
            self.forget(&store)?;
        }
        verdict.map_err(|limit| budget::refusal(&limit, now))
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
