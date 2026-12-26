use super::{feed, trials, UsageReaderPresence, UsageService, RETENTION_MS, SPENDING_TRACKER};
use crate::{
    clock::{Clock, SystemClock},
    jobs::{
        accounting_snapshot_in_transaction, terminal_in_transaction, AccountingSnapshot,
        ToolJobTask, VendorWork, TOOL_PRINCIPAL,
    },
    store::{read_u64, Migration, Store},
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    jobs::JobOutput,
    usage::*,
    CheckError, MESSAGE_MAX, USAGE_RECORD_MAX,
};
use cortexkit_role_routing::account::AccountForAnswer;
use rusqlite::{params, OptionalExtension, Transaction};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard,
};

const PRUNE_INTERVAL_MS: u64 = 24 * 60 * 60 * 1000;
const PRUNE_BATCH: usize = 1_000;

pub(super) const MIGRATIONS: &[Migration] = &[
    Migration {
        module: "usage",
        version: 1,
        sql: include_str!("schema.sql"),
    },
    Migration {
        module: "usage",
        version: 2,
        sql: include_str!("bus_cursor.sql"),
    },
    Migration {
        module: "usage",
        version: 3,
        sql: include_str!("feed_identity.sql"),
    },
    Migration {
        module: "usage",
        version: 4,
        sql: include_str!("retention.sql"),
    },
    Migration {
        module: "usage",
        version: 5,
        sql: include_str!("unfinished_void.sql"),
    },
    Migration {
        module: "usage",
        version: 6,
        sql: include_str!("paid_attempts.sql"),
    },
    Migration {
        module: "usage",
        version: 7,
        sql: include_str!("engine_trials.sql"),
    },
    Migration {
        module: "usage",
        version: 8,
        sql: include_str!("attempt_sent.sql"),
    },
];

/// Accounting owns no detached tasks. The lifecycle lock drains each operation
/// before shutdown returns, so a replacement can safely sweep the shared store.
pub struct Usage {
    store: Arc<Mutex<Store>>,
    witness_stale: Arc<AtomicBool>,
    reader: String,
    reader_presence: Option<Arc<dyn UsageReaderPresence>>,
    clock: Arc<dyn Clock>,
    stopped: Mutex<bool>,
}

/// The encoded size of a feed page, kept as entries are added so that each of
/// them is encoded only once. It leaves out the digits of the read position,
/// which change with every entry.
pub(super) struct PageSize(usize);

impl PageSize {
    /// `answer` is the page before its first entry.
    pub(super) fn new(answer: &UsageReadAnswer) -> Result<Self, Refusal> {
        let zero = encoded_len(&answer.clone().with_last_seq(0))?;
        // Take off the digit of that position, and the comma that `add` counts
        // for every entry but the first one doesn't have.
        Ok(Self(zero - 2))
    }

    /// Counts the entry in if the page with it still fits one message.
    pub(super) fn add(&mut self, seq: u64, entry: &impl Serialize) -> Result<bool, Refusal> {
        let digits = seq.checked_ilog10().map_or(1, |power| power as usize + 1);
        let size = self.0 + 1 + encoded_len(entry)?;
        let fits = size + digits <= MESSAGE_MAX;
        if fits {
            self.0 = size;
        }
        Ok(fits)
    }
}

fn encoded_len(value: &impl Serialize) -> Result<usize, Refusal> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| storage())
}

enum AttemptAdmission<'a> {
    Durable,
    Scoped(Option<&'a AccountForAnswer>),
}

impl Usage {
    /// Spending Tracker is the only module that reads and acknowledges the usage feed.
    pub fn for_spending_tracker(store: Arc<Mutex<Store>>) -> Self {
        Self::new(store, format!("reserved:{SPENDING_TRACKER}"))
    }

    pub fn new(store: Arc<Mutex<Store>>, usage_reader: String) -> Self {
        let witness_stale = store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .usage_witness
            .staleness();
        Self {
            store,
            witness_stale,
            reader: usage_reader,
            reader_presence: None,
            clock: Arc::new(SystemClock),
            stopped: Mutex::new(false),
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_reader_presence(mut self, presence: Arc<dyn UsageReaderPresence>) -> Self {
        self.reader_presence = Some(presence);
        self
    }

    fn lease(&self) -> Result<MutexGuard<'_, bool>, Refusal> {
        let guard = self.stopped.lock().map_err(|_| storage())?;
        if *guard {
            return Err(refuse("usage_unavailable"));
        }
        Ok(guard)
    }

    fn admit(&self, principal: &str) -> Result<(), Refusal> {
        if principal != self.reader {
            return Err(refuse("feed_not_admitted"));
        }
        Ok(())
    }

    fn start(
        &self,
        principal: &str,
        job: &str,
        attempt: u32,
        started_at_ms: u64,
        admission: AttemptAdmission<'_>,
    ) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        if attempt == 0 {
            return Err(field("invalid_params", "attempt"));
        }
        let mut store = self.store.lock().map_err(|_| storage())?;
        store.prepare_usage_feed().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let row = accounting_snapshot_in_transaction(&tx, job)?;
        if row.principal != principal {
            return Err(refuse("unknown_job"));
        }
        let admission = match admission {
            AttemptAdmission::Durable if !row.tool_job => row.admission.as_ref(),
            AttemptAdmission::Scoped(admission) if row.tool_job => admission,
            _ => return Err(refuse("call_closed")),
        };
        if let Some(existing) = template(&tx, job)? {
            if existing.record_id == record_id(job, attempt)
                && existing.started_at_ms == started_at_ms
            {
                return Ok(());
            }
            return Err(refuse("attempt_already_started"));
        }
        // It can have been switched off while the job waited in the queue.
        let engine = &row.engine;
        if trials::switched_off(&tx, Some(&engine.provider), &engine.model)
            .map_err(|_| storage())?
        {
            return Err(trials::refusal());
        }
        crate::jobs::start_in_transaction(&tx, job, started_at_ms)?;
        let mut record = UsageRecord::new(
            record_id(job, attempt),
            principal.to_owned(),
            row.engine.provider,
            row.engine.model,
            if row.engine.local {
                ChargeBasis::Local
            } else {
                ChargeBasis::Vendor
            },
            UsageStatus::Cancelled,
        )
        .with_job_id(job.to_owned())
        .with_times(started_at_ms, started_at_ms);
        record.decision_id = row.request.decision_id;
        record.budget_request_id = row.budget_request_id;
        record.caller =
            super::caller_attribution(row.request.agent_id, row.caller_device, row.caller_purpose);
        if !row.engine.local {
            let admission = admission.ok_or_else(|| refuse("admission_missing"))?;
            record.credential_ref = Some(admission.account.credential_id.clone());
            record.auth_method = Some(AuthMethod::ApiKey);
        }
        check_usage_record(&record).map_err(check_error)?;
        tx.execute(
            "INSERT INTO usage_attempts(job_id,attempt,record_id,template) VALUES (?1,?2,?3,?4)",
            params![
                job,
                attempt,
                record.record_id,
                serde_json::to_vec(&record).map_err(|_| storage())?
            ],
        )
        .map_err(|_| storage())?;
        let paid = record.charge_basis != ChargeBasis::Local;
        if paid {
            feed::count_paid_attempt(&tx).map_err(|_| storage())?;
        }
        tx.commit().map_err(|_| storage())?;
        if paid {
            // The provider can charge from here on, however this program ends. The
            // send doesn't depend on whether the mark could be written.
            store.checkpoint_usage_feed();
        }
        Ok(())
    }

    fn finish(
        &self,
        record: UsageRecord,
        outcome: Option<Result<JobOutput, Failure>>,
    ) -> Result<UsageRecord, Refusal> {
        let _lease = self.lease()?;
        let job = record
            .job_id
            .as_deref()
            .ok_or_else(|| field("invalid_usage_record", "job_id"))?;
        let mut store = self.store.lock().map_err(|_| storage())?;
        store.prepare_usage_feed().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let mut fixed = template(&tx, job)?.ok_or_else(|| refuse("attempt_not_started"))?;
        if fixed.principal != record.principal {
            return Err(refuse("unknown_job"));
        }
        // Replays never alter bytes or consume another feed sequence.
        if recorded(&tx, &fixed.record_id)? {
            let bytes: Vec<u8> = tx
                .query_row(
                    "SELECT bytes FROM usage_entries WHERE record_id=?1",
                    [&fixed.record_id],
                    |row| row.get(0),
                )
                .map_err(|_| storage())?;
            return serde_json::from_slice(&bytes).map_err(|_| storage());
        }
        let mut snapshot = accounting_snapshot_in_transaction(&tx, job)?;
        let ended_now = match outcome {
            Some(outcome) => {
                terminal_in_transaction(&tx, job, &mut snapshot, outcome, record.finished_at_ms)?
            }
            None => false,
        };
        copy_terminal(&mut fixed, &snapshot)?;
        fixed.measurements = record.measurements;
        if fixed.status != UsageStatus::Done {
            // A cancel or deadline can win after a successful vendor reply.
            // Request-derived counts are only billable when Done wins.
            for measurement in &mut fixed.measurements {
                if measurement.measure == Measure::Billed
                    && measurement.source == Source::RequestDerived
                {
                    measurement.measure = Measure::Observed;
                }
            }
        }
        fixed.incomplete = record.incomplete && unknown_paid_terminal(&fixed);
        fixed.selectors = record.selectors;
        if fixed.charge_basis != ChargeBasis::Local {
            fixed.vendor_request_id = record
                .vendor_request_id
                .as_deref()
                .map(bounded_vendor_request_id);
        }
        let switched_off = insert(&tx, &fixed, self.clock.now_ms())?;
        tx.commit().map_err(|_| storage())?;
        store.checkpoint_usage_feed();
        if switched_off {
            store.notify_engine_switched_off();
        }
        if ended_now {
            if let Some(failure) = &snapshot.failure {
                crate::jobs::log_failure(
                    job,
                    &snapshot.principal,
                    &snapshot.request,
                    &snapshot.engine,
                    failure,
                );
            }
        }
        store.notify_usage_committed();
        Ok(fixed)
    }

    fn prune_batch(&self, now_ms: u64, reader_absent: bool) -> Result<bool, Refusal> {
        let _lease = self.lease()?;
        let mut store = self.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let cutoff = sql_time(now_ms.saturating_sub(RETENTION_MS));
        tx.execute(
            "UPDATE usage_retention SET cutoff_ms=?1 WHERE id=1",
            [cutoff],
        )
        .map_err(|_| storage())?;
        let deleted = {
            let mut statement = tx
                .prepare(
                    "DELETE FROM usage_entries WHERE seq IN (
                    SELECT seq FROM usage_entries WHERE written_at_ms < ?1
                    AND (?3 OR seq <= (SELECT through_seq FROM usage_watermark WHERE id=1))
                    ORDER BY written_at_ms,seq LIMIT ?2
                ) RETURNING record_id",
                )
                .map_err(|_| storage())?;
            let ids = statement
                .query_map(params![cutoff, PRUNE_BATCH as i64, reader_absent], |row| {
                    row.get::<_, Option<String>>(0)
                })
                .map_err(|_| storage())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| storage())?;
            ids
        };
        if deleted.iter().any(Option::is_some) {
            // A replay can still need its template while the immutable entry is retained.
            let mut delete_attempt = tx
                .prepare(
                    "DELETE FROM usage_attempts WHERE record_id=?1 AND EXISTS (
                    SELECT 1 FROM jobs WHERE id=usage_attempts.job_id AND ended_at_ms < ?2
                )",
                )
                .map_err(|_| storage())?;
            for record_id in deleted.iter().flatten() {
                delete_attempt
                    .execute(params![record_id, cutoff])
                    .map_err(|_| storage())?;
            }
        }
        let more = deleted.len() == PRUNE_BATCH;
        tx.execute(
            "UPDATE usage_retention SET cutoff_ms=NULL,
             last_pruned_at_ms=COALESCE(?1,last_pruned_at_ms) WHERE id=1",
            [(!more).then(|| sql_time(now_ms))],
        )
        .map_err(|_| storage())?;
        tx.commit().map_err(|_| storage())?;
        Ok(more)
    }
}

#[async_trait]
impl UsageService for Usage {
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        let _lease = self.lease()?;
        let store = self.store.lock().map_err(|_| storage())?;
        store
            .connection()
            .query_row(
                "SELECT last_pruned_at_ms FROM usage_retention WHERE id=1",
                [],
                |row| crate::store::read_optional_u64(row, 0),
            )
            .map(|last| Some(last.map_or(0, |ms| ms.saturating_add(PRUNE_INTERVAL_MS))))
            .map_err(|_| storage())
    }

    async fn fire_timer(&self, now_ms: u64) -> Result<(), Refusal> {
        if self.next_timer_ms().await?.is_some_and(|due| now_ms >= due) {
            // The media contract's retention rule (media.feed.retention) allows
            // pruning unacknowledged entries only when the reader is confirmed
            // absent. Check anew for each sweep.
            let reader_absent = match (&self.reader_presence, self.reader.strip_prefix("reserved:"))
            {
                (Some(presence), Some(module_id)) if !module_id.is_empty() => {
                    presence.is_installed(module_id).await == Some(false)
                }
                _ => false,
            };
            while self.prune_batch(now_ms, reader_absent)? {
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    fn mark_attempt_sent(&self, job: &str, release_budget: bool) -> Result<(), Refusal> {
        let mark = || -> Result<(), Refusal> {
            let mut store = self.store.lock().map_err(|_| storage())?;
            let tx = store.transaction().map_err(|_| storage())?;
            if release_budget {
                crate::jobs::mark_budget_sent(&tx, job)?;
            }
            tx.execute("UPDATE usage_attempts SET sent=1 WHERE job_id=?1", [job])
                .map_err(|_| storage())?;
            tx.commit().map_err(|_| storage())
        };
        if mark().is_err() && release_budget {
            // The new accounting mark must not stop work that could send before.
            // Still do the required budget transition, as if there were no mark.
            let store = self.store.lock().map_err(|_| storage())?;
            crate::jobs::mark_budget_sent(store.connection(), job)?;
        }
        Ok(())
    }
    fn save_vendor_work(&self, job: &str, work: &VendorWork) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let store = self.store.lock().map_err(|_| storage())?;
        crate::jobs::save_vendor_work(store.connection(), job, work)
    }
    fn discard_attempt(&self, job: &str) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let store = self.store.lock().map_err(|_| storage())?;
        // A cancellation can finish the attempt first; its entry then stays.
        store
            .connection()
            .execute(
                "DELETE FROM usage_attempts WHERE job_id=?1 AND NOT EXISTS (
                    SELECT 1 FROM usage_entries WHERE record_id=usage_attempts.record_id)",
                [job],
            )
            .map(|_| ())
            .map_err(|_| storage())
    }
    fn feed_witness_stale(&self) -> bool {
        self.witness_stale.load(Ordering::Acquire) || self.store.is_poisoned()
    }

    fn bus_wake(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.store.lock().ok().map(|store| store.usage_changed())
    }

    async fn bus_next(&self) -> Result<Option<UsageEntry>, Refusal> {
        let _lease = self.lease()?;
        let store = self.store.lock().map_err(|_| storage())?;
        let next = store.connection().query_row(
            "SELECT seq,bytes FROM usage_entries WHERE seq > (SELECT through_seq FROM usage_bus_cursor WHERE id=1) ORDER BY seq LIMIT 1",
            [], |row| Ok((read_u64(row, 0)?, row.get(1)?)),
        ).optional().map_err(|_| storage())?;
        Ok(next.map(|(seq, bytes)| entry(seq, bytes)))
    }

    async fn bus_advance(&self, seq: u64) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let mut store = self.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        // Advance only the next entry; a failed publish cannot strand an earlier fact.
        tx.execute("UPDATE usage_bus_cursor SET through_seq=?1 WHERE id=1 AND ?1=(SELECT MIN(seq) FROM usage_entries WHERE seq>through_seq)", [i64::try_from(seq).map_err(|_| storage())?]).map_err(|_| storage())?;
        tx.commit().map_err(|_| storage())
    }

    async fn read(
        &self,
        principal: &str,
        request: UsageReadRequest,
    ) -> Result<UsageReadAnswer, Refusal> {
        self.admit(principal)?;
        check_usage_read(&request).map_err(check_error)?;
        let mut answer = (|| -> Result<UsageReadAnswer, Refusal> {
            let _lease = self.lease()?;
            let mut store = self.store.lock().map_err(|_| storage())?;
            store.prepare_usage_feed().map_err(|_| storage())?;
            let conn = store.connection();
            let feed = feed::head(conn).map_err(|_| storage())?;
            let mut answer = UsageReadAnswer::new(Vec::new()).with_feed(feed.clone());
            let watermark: u64 = conn
                .query_row(
                    "SELECT through_seq FROM usage_watermark WHERE id=1",
                    [],
                    |row| read_u64(row, 0),
                )
                .map_err(|_| storage())?;
            let Ok(after) = i64::try_from(request.after_seq.unwrap_or(0).max(watermark)) else {
                return Ok(answer);
            };
            let mut size = PageSize::new(&answer)?;
            let limit = i64::try_from(request.limit).map_err(|_| storage())?;
            let mut statement = conn
                .prepare("SELECT seq,bytes FROM usage_entries WHERE seq>?1 ORDER BY seq LIMIT ?2")
                .map_err(|_| storage())?;
            let rows = statement
                .query_map(params![after, limit], |row| {
                    Ok((read_u64(row, 0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .map_err(|_| storage())?;
            for row in rows {
                let (seq, bytes) = row.map_err(|_| storage())?;
                let entry = entry(seq, bytes);
                if !size.add(seq, &entry)? {
                    break;
                }
                answer.entries.push(entry);
                answer.last_seq = Some(seq);
            }
            drop(statement);
            if answer.last_seq.unwrap_or(0) > store.usage_witness.witnessed_through(&feed) {
                store.retry_usage_checkpoint();
                // A cursor must not advance past the last durably witnessed sequence.
                let through = store.usage_witness.witnessed_through(&feed);
                answer.entries.retain(|entry| entry.seq <= through);
                answer.last_seq = answer.entries.last().map(|entry| entry.seq);
            }
            Ok(answer)
        })()?;
        let has_incomplete_job =
            |record: &UsageRecord| record.job_id.is_some() && record.incomplete;
        if answer
            .entries
            .iter()
            .filter_map(|entry| entry.record.as_ref())
            .any(has_incomplete_job)
        {
            // Catalog changes can change only this member on replay. The full record
            // remains immutable, and no store lock is held during the catalog lookup.
            let supported = match (&self.reader_presence, self.reader.strip_prefix("reserved:")) {
                (Some(presence), Some(module)) => {
                    presence
                        .declares(module, cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY)
                        .await
                }
                _ => false,
            };
            if !supported {
                for record in answer
                    .entries
                    .iter_mut()
                    .filter_map(|entry| entry.record.as_mut())
                {
                    if record.job_id.is_some() {
                        record.incomplete = false;
                    }
                }
            }
        }
        Ok(answer)
    }

    async fn ack(
        &self,
        principal: &str,
        request: UsageAckRequest,
    ) -> Result<UsageAckAnswer, Refusal> {
        self.admit(principal)?;
        let _lease = self.lease()?;
        let mut store = self.store.lock().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let watermark = tx
            .query_row(
                "SELECT through_seq FROM usage_watermark WHERE id=1",
                [],
                |row| read_u64(row, 0),
            )
            .map_err(|_| storage())?;
        let highest = feed::head(&tx).map_err(|_| storage())?.head_seq;
        let answer = usage_ack(request.through_seq, watermark, highest).map_err(check_error)?;
        tx.execute(
            "UPDATE usage_watermark SET through_seq=?1 WHERE id=1",
            [i64::try_from(answer.acked_through_seq).map_err(|_| storage())?],
        )
        .map_err(|_| storage())?;
        tx.commit().map_err(|_| storage())?;
        Ok(answer)
    }

    async fn attempt_started(
        &self,
        principal: &str,
        job: &str,
        attempt: u32,
        started_at_ms: u64,
    ) -> Result<(), Refusal> {
        self.start(
            principal,
            job,
            attempt,
            started_at_ms,
            AttemptAdmission::Durable,
        )
    }

    fn attempt_started_tool(
        &self,
        task: &ToolJobTask,
        attempt: u32,
        started_at_ms: u64,
        admission: Option<&AccountForAnswer>,
    ) -> Result<(), Refusal> {
        task.call().while_open(|| {
            self.start(
                TOOL_PRINCIPAL,
                task.job_id(),
                attempt,
                started_at_ms,
                AttemptAdmission::Scoped(admission),
            )
        })
    }

    async fn finalize(&self, record: UsageRecord) -> Result<(), Refusal> {
        if record.job_id.is_none() {
            let _lease = self.lease()?;
            let mut store = self.store.lock().map_err(|_| storage())?;
            store.prepare_usage_feed().map_err(|_| storage())?;
            let tx = store.transaction().map_err(|_| storage())?;
            insert_record_in_transaction(&tx, &record, self.clock.now_ms())?;
            tx.commit().map_err(|_| storage())?;
            store.checkpoint_usage_feed();
            store.notify_usage_committed();
            return Ok(());
        }
        let outcome = if record.status == UsageStatus::Failed {
            Some(Err(record
                .failure
                .clone()
                .ok_or_else(|| field("invalid_usage_record", "failure"))?))
        } else {
            None
        };
        self.finish(record, outcome).map(|_| ())
    }

    async fn finalize_attempt(
        &self,
        record: UsageRecord,
        outcome: Result<JobOutput, Failure>,
    ) -> Result<UsageRecord, Refusal> {
        self.finish(record, Some(outcome))
    }

    async fn startup(&self) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let now = self.clock.now_ms();
        let cutoff = now.saturating_sub(RETENTION_MS);
        let mut store = self.store.lock().map_err(|_| storage())?;
        store.prepare_usage_feed().map_err(|_| storage())?;
        let tx = store.transaction().map_err(|_| storage())?;
        let jobs = {
            let mut statement = tx.prepare("SELECT job_id FROM usage_attempts WHERE NOT EXISTS (SELECT 1 FROM usage_entries WHERE usage_entries.record_id=usage_attempts.record_id) ORDER BY job_id").map_err(|_| storage())?;
            let values = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|_| storage())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| storage())?;
            values
        };
        let mut inserted = false;
        for job in jobs {
            let row = accounting_snapshot_in_transaction(&tx, &job)?;
            if matches!(row.status.as_str(), "queued" | "running") {
                continue;
            }
            // Retention can remove the published entry before its job is removed.
            if row.ended_at_ms.is_some_and(|ended| ended < cutoff) {
                continue;
            }
            inserted |= insert_ended(&tx, &job, &row, now)?;
        }
        tx.commit().map_err(|_| storage())?;
        if inserted {
            store.checkpoint_usage_feed();
        }
        store.notify_usage_committed();
        Ok(())
    }

    async fn recovery_finished(&self) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let store = self.store.lock().map_err(|_| storage())?;
        feed::unfinished_is_settled(store.connection()).map_err(|_| storage())
    }

    async fn shutdown(&self) -> Result<(), Refusal> {
        *self.stopped.lock().map_err(|_| storage())? = true;
        Ok(())
    }

    async fn seed_usage_entry(&self, bytes: Vec<u8>) -> Result<(), Refusal> {
        let _lease = self.lease()?;
        let mut store = self.store.lock().map_err(|_| storage())?;
        store.prepare_usage_feed().map_err(|_| storage())?;
        store
            .connection()
            .execute(
                "INSERT INTO usage_entries(bytes,written_at_ms) VALUES (?1,?2)",
                params![bytes, sql_time(self.clock.now_ms())],
            )
            .map_err(|_| storage())?;
        store.checkpoint_usage_feed();
        store.notify_usage_committed();
        Ok(())
    }
}

fn record_id(job: &str, attempt: u32) -> String {
    format!("{job}/{attempt}")
}

fn template(tx: &Transaction<'_>, job: &str) -> Result<Option<UsageRecord>, Refusal> {
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT template FROM usage_attempts WHERE job_id=?1",
            [job],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| storage())?;
    bytes
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| storage()))
        .transpose()
}

/// Writes the entry of an attempt that nobody runs any more, from what was known when
/// it started. False if it already has one, or if it never started.
fn insert_ended(
    tx: &Transaction<'_>,
    job: &str,
    row: &AccountingSnapshot,
    now_ms: u64,
) -> Result<bool, Refusal> {
    let Some(mut record) = template(tx, job)? else {
        return Ok(false);
    };
    if recorded(tx, &record.record_id)? {
        return Ok(false);
    }
    copy_terminal(&mut record, row)?;
    if unknown_paid_terminal(&record) {
        record.incomplete = tx
            .query_row(
                "SELECT sent FROM usage_attempts WHERE job_id=?1",
                [job],
                |row| row.get(0),
            )
            .map_err(|_| storage())?;
    }
    insert(tx, &record, now_ms)?;
    Ok(true)
}

fn unknown_paid_terminal(record: &UsageRecord) -> bool {
    record.charge_basis != ChargeBasis::Local
        && matches!(record.status, UsageStatus::Failed | UsageStatus::Cancelled)
        && !record
            .measurements
            .iter()
            .any(|m| m.measure == Measure::Billed)
}

/// Like the start does for all jobs that ended without their entry, for one that ends
/// later without an attempt of this process.
pub(crate) fn record_ended(store: &mut Store, job: &str, now_ms: u64) -> Result<(), Refusal> {
    store.prepare_usage_feed().map_err(|_| storage())?;
    let tx = store.transaction().map_err(|_| storage())?;
    let row = accounting_snapshot_in_transaction(&tx, job)?;
    let inserted = insert_ended(&tx, job, &row, now_ms)?;
    tx.commit().map_err(|_| storage())?;
    if inserted {
        store.checkpoint_usage_feed();
        store.notify_usage_committed();
    }
    Ok(())
}

fn recorded(tx: &Transaction<'_>, id: &str) -> Result<bool, Refusal> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM usage_entries WHERE record_id=?1)",
        [id],
        |row| row.get(0),
    )
    .map_err(|_| storage())
}

/// Whether an attempt's entry still has to be written to the feed. After the
/// feed's own retention a missing entry may have been published and pruned, so
/// startup never writes it again, and it isn't owed either.
pub(crate) fn job_entry_owed(
    tx: &Transaction<'_>,
    job: &str,
    ended_at_ms: i64,
    now_ms: u64,
) -> Result<bool, Refusal> {
    if ended_at_ms < sql_time(now_ms.saturating_sub(RETENTION_MS)) {
        return Ok(false);
    }
    tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM usage_attempts WHERE job_id=?1 AND NOT EXISTS (
             SELECT 1 FROM usage_entries WHERE record_id=usage_attempts.record_id))",
    )
    .and_then(|mut statement| statement.query_row([job], |row| row.get(0)))
    .map_err(|_| storage())
}

/// Drop what was kept to finish the job's accounting. Its feed entry stays.
pub(crate) fn forget_job(tx: &Transaction<'_>, job: &str) -> Result<(), Refusal> {
    tx.prepare_cached("DELETE FROM usage_attempts WHERE job_id=?1")
        .and_then(|mut statement| statement.execute([job]))
        .map(|_| ())
        .map_err(|_| storage())
}

fn copy_terminal(record: &mut UsageRecord, row: &AccountingSnapshot) -> Result<(), Refusal> {
    record.status = match row.status.as_str() {
        "done" => UsageStatus::Done,
        "failed" => UsageStatus::Failed,
        "cancelled" => UsageStatus::Cancelled,
        _ => return Err(refuse("job_not_terminal")),
    };
    record.failure = row.failure.clone();
    record.finished_at_ms = row.ended_at_ms.ok_or_else(storage)?;
    Ok(())
}

fn sql_time(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

/// Writes the entry and what it says about the engine. True means that the
/// engine is switched off now.
fn insert(tx: &Transaction<'_>, record: &UsageRecord, written_at_ms: u64) -> Result<bool, Refusal> {
    check_usage_record(record).map_err(check_error)?;
    tx.execute(
        "INSERT INTO usage_entries(record_id,bytes,written_at_ms) VALUES (?1,?2,?3)",
        params![
            record.record_id,
            serde_json::to_vec(record).map_err(|_| storage())?,
            sql_time(written_at_ms)
        ],
    )
    .map_err(|_| storage())?;
    trials::learn(tx, record).map_err(|_| storage())
}

/// Stream and call owners share their terminal transaction with the usage feed.
/// Record ids are stable across recovery; a replay must not allocate a sequence.
pub(crate) fn insert_record_in_transaction(
    tx: &Transaction<'_>,
    record: &UsageRecord,
    written_at_ms: u64,
) -> Result<UsageRecord, Refusal> {
    check_usage_record(record).map_err(check_error)?;
    if record.job_id.is_some() {
        return Err(field("invalid_usage_record", "job_id"));
    }
    let call_terminal = record.status == UsageStatus::Ended
        || (record.status == UsageStatus::Failed
            && record.call_id.is_some()
            && record.failure.as_ref().is_some_and(|failure| {
                failure.code == cortexkit_role_media::errors::SPEND_LIMIT_REACHED
            }));
    if record.call_id.is_some() != call_terminal {
        return Err(field("invalid_usage_record", "status"));
    }
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT bytes FROM usage_entries WHERE record_id=?1",
            [&record.record_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| storage())?;
    if let Some(bytes) = bytes {
        let fixed: UsageRecord = serde_json::from_slice(&bytes).map_err(|_| storage())?;
        if fixed.principal != record.principal
            || fixed.stream_id != record.stream_id
            || fixed.call_id != record.call_id
            || fixed.job_id.is_some()
        {
            return Err(field("invalid_usage_record", "record_id"));
        }
        return Ok(fixed);
    }
    insert(tx, record, written_at_ms)?;
    Ok(record.clone())
}

fn entry(seq: u64, bytes: Vec<u8>) -> UsageEntry {
    if bytes.len() > USAGE_RECORD_MAX {
        return UsageEntry::new(seq).with_raw(
            RawEntry::new(String::new(), "oversize".to_owned())
                .with_bytes(bytes.len() as u64)
                .with_sha256(format!("{:x}", Sha256::digest(&bytes))),
        );
    }
    match serde_json::from_slice::<UsageRecord>(&bytes) {
        Ok(record) if check_usage_record(&record).is_ok() => {
            UsageEntry::new(seq).with_record(record)
        }
        _ => UsageEntry::new(seq).with_raw(RawEntry::new(
            STANDARD.encode(bytes),
            "undecodable".to_owned(),
        )),
    }
}

fn check_error(error: CheckError) -> Refusal {
    let mut refusal = refuse(&error.code);
    if let Some(name) = error.field {
        refusal
            .detail
            .members
            .insert("field".to_owned(), name.into());
    }
    refusal
}
fn field(code: &str, field: &str) -> Refusal {
    let mut refusal = refuse(code);
    refusal
        .detail
        .members
        .insert("field".to_owned(), field.into());
    refusal
}
fn refuse(code: &str) -> Refusal {
    Refusal::new(
        code.to_owned(),
        code.to_owned(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}
fn storage() -> Refusal {
    Refusal::new(
        "storage_unavailable".to_owned(),
        "usage store unavailable".to_owned(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}
