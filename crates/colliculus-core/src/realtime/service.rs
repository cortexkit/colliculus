use super::{
    gemini_applied_lines, CallBinding, EndMessage, ForkRecord, GeminiBinding, GeminiCancel,
    GeminiCheck, GeminiDuty, GeminiEnd, GeminiHandOff, GeminiHandOffAttempt, GeminiHandOffState,
    GeminiPass, GeminiPendingEnd, GeminiReply, GeminiSetup, GeminiVoiceCleanup, OpenaiLiveAnswer,
    OpenaiLiveAttach, OpenaiLiveBinding, OpenaiLiveChange, OpenaiLiveDuty, OpenaiLiveEnd,
    OpenaiLiveSetup, Record, TokenReferenceKey, Work, OPENAI_LIVE_DELEGATIONS_MAX,
    RETIRED_PROTOCOL,
};
use crate::{
    budget::Hold,
    retention::SweepTimer,
    store::Store,
    usage::{insert_record_in_transaction, RETENTION_MS},
};
use cortexkit_role_media::{
    errors::{Failure, Refusal, RefusalClass, RefusalDetail},
    handoff::hand_off_send_id,
    realtime::{
        CallEndedAnswer, CallProtocol, CallReportBody, CallStatus, RealtimePurpose,
        TranscriptSpeaker,
    },
    usage::{
        check_call_usage_records, check_usage_record, AuthMethod, ChargeBasis, Measurement,
        UsageRecord, UsageStatus,
    },
};
use cortexkit_role_routing::{account::AccountForAnswer, observe::AccountObserveRequest};
use rusqlite::{params, OptionalExtension, Transaction};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// This store owns no background work and stores no phone tokens.
/// Callers migrate both realtime and usage before creating live work.
pub struct RealtimeStore {
    pub(super) store: Arc<Mutex<Store>>,
    pub(super) prune: SweepTimer,
}

impl RealtimeStore {
    pub fn new(store: Arc<Mutex<Store>>) -> Self {
        Self {
            store,
            prune: SweepTimer::new(RETENTION_MS),
        }
    }

    fn transaction<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        self.transact(false, |tx| action(tx).map(|result| (result, false)))
    }

    fn usage_transaction<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), Refusal>,
    ) -> Result<T, Refusal> {
        self.transact(true, action)
    }

    fn transact<T>(
        &self,
        may_write_usage: bool,
        action: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), Refusal>,
    ) -> Result<T, Refusal> {
        let mut store = self.store.lock().map_err(|_| storage())?;
        if may_write_usage {
            store.prepare_usage_feed().map_err(db)?;
        }
        let tx = store.transaction().map_err(db)?;
        let (result, wrote_usage) = action(&tx)?;
        tx.commit().map_err(db)?;
        if wrote_usage {
            store.checkpoint_usage_feed();
        }
        store.notify_usage_committed();
        Ok(result)
    }

    /// Initialize once with cryptographically random bytes supplied by the token
    /// codec. Subsequent calls return the original key, including after restart.
    pub fn token_reference_key(&self, candidate: &[u8; 32]) -> Result<TokenReferenceKey, Refusal> {
        self.transaction(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO realtime_key(id,bytes) VALUES (1,?1)",
                [candidate.as_slice()],
            )
            .map_err(db)?;
            let bytes: Vec<u8> = tx
                .query_row("SELECT bytes FROM realtime_key WHERE id=1", [], |row| {
                    row.get(0)
                })
                .map_err(db)?;
            Ok(TokenReferenceKey(bytes.try_into().map_err(|_| storage())?))
        })
    }

    /// Persist setup before opening the vendor connection. Only a started
    /// stream can later publish usage.
    pub fn begin_stream(
        &self,
        usage: UsageRecord,
        admission: AccountForAnswer,
        base_url: String,
    ) -> Result<Record, Refusal> {
        if usage.stream_id.is_none() || usage.call_id.is_some() {
            return Err(invalid());
        }
        let record = new_record(usage, admission, base_url, Work::Stream { started: false })?;
        self.transaction(|tx| {
            if lookup(tx, "stream", &record.usage.principal, work_id(&record))?.is_some() {
                return Err(refuse("stream_id_reuse"));
            }
            insert(tx, &record)?;
            Ok(record)
        })
    }

    pub fn stream(&self, principal: &str, stream_id: &str) -> Result<Option<Record>, Refusal> {
        self.transaction(|tx| lookup(tx, "stream", principal, stream_id))
    }

    /// The record an earlier version kept of a call of the retired protocol.
    pub fn retired_call(&self, principal: &str, call_id: &str) -> Result<Option<Record>, Refusal> {
        self.transaction(|tx| {
            Ok(lookup(tx, "call", principal, call_id)?
                .filter(|record| matches!(record.work, Work::Call { .. })))
        })
    }

    /// Reserve the principal/call key before creating the interaction, refusing any
    /// call id already recorded or ended.
    pub fn begin_gemini(
        &self,
        usage: UsageRecord,
        admission: AccountForAnswer,
        base_url: String,
        setup: GeminiSetup,
    ) -> Result<Record, Refusal> {
        if usage.call_id.is_none()
            || usage.stream_id.is_some()
            || usage.decision_id.is_none()
            || setup.purpose != RealtimePurpose::VoiceFront
        {
            return Err(invalid());
        }
        let mut record = new_record(
            usage,
            admission,
            base_url,
            Work::Gemini(Box::new(GeminiBinding {
                agent_id: setup.agent_id,
                purpose: setup.purpose,
                hold_id: setup.hold_id,
                interaction_id: None,
                passes: Vec::new(),
                first_pass_at_ms: None,
                attached: None,
                renewal_attempt: 0,
                end_reason: None,
                slot_pending: false,
                cancel: None,
                reports: Vec::new(),
                handoffs: Vec::new(),
                replies: Vec::new(),
                ended_answer: None,
                voice_cleanup: None,
            })),
        )?;
        record.forks.push(setup.fork);
        self.transaction(|tx| {
            if lookup(tx, "call", &record.usage.principal, work_id(&record))?.is_some()
                || ended_answer(tx, &record.usage.principal, work_id(&record))?.is_some()
            {
                return Err(refuse("call_id_reuse"));
            }
            insert(tx, &record)?;
            Ok(record)
        })
    }

    /// Reserve the principal/call key for an `openai_live` call before its
    /// vendor session is created, refusing any call id already recorded or ended.
    pub fn begin_openai_live(
        &self,
        usage: UsageRecord,
        admission: AccountForAnswer,
        base_url: String,
        setup: OpenaiLiveSetup,
    ) -> Result<Record, Refusal> {
        if usage.call_id.is_none()
            || usage.stream_id.is_some()
            || usage.decision_id.is_none()
            || setup.purpose != RealtimePurpose::VoiceFront
        {
            return Err(invalid());
        }
        let model = usage.model.clone();
        let mut record = new_record(
            usage,
            admission,
            base_url,
            Work::OpenaiLive(Box::new(OpenaiLiveBinding {
                agent_id: setup.agent_id,
                purpose: setup.purpose,
                model,
                offer_sha256: setup.offer_sha256,
                hold_id: setup.hold_id,
                attached: None,
                ended_answer: None,
                lease_end_pending: false,
                usage: None,
                video_ms: None,
                delegations: Vec::new(),
                transcript: None,
                transcript_pending: false,
            })),
        )?;
        record.forks.push(setup.fork);
        self.transaction(|tx| {
            if lookup(tx, "call", &record.usage.principal, work_id(&record))?.is_some()
                || ended_answer(tx, &record.usage.principal, work_id(&record))?.is_some()
            {
                return Err(refuse("call_id_reuse"));
            }
            insert(tx, &record)?;
            Ok(record)
        })
    }

    /// The contract's call attach for `openai_live`, committed once the vendor
    /// create was sent. `created` is the session id and answer when the create
    /// succeeded; without them a session may still exist, so the call counts
    /// as started but not served. The call's usage clock starts here.
    pub fn attach_openai_live(
        &self,
        record_id: &str,
        created: Option<(String, OpenaiLiveAnswer)>,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            if created.as_ref().is_some_and(|(id, _)| id.is_empty()) {
                return Err(invalid());
            }
            let served = created.is_some();
            let binding = openai_live(&mut record)?;
            if binding.attached.is_some() {
                return Err(invalid());
            }
            let (vendor_session_id, answer) = created.unzip();
            binding.attached = Some(OpenaiLiveAttach {
                vendor_session_id,
                answer,
            });
            record.admission_served = served;
            record.usage.started_at_ms = now_ms;
            record.usage.finished_at_ms = now_ms;
            save_openai_live(tx, &mut record)?;
            Ok(record)
        })
    }

    /// The first end commits the ended answer and, for an attached call, its
    /// usage record; a later end returns the committed record unchanged with
    /// `false`. The usage contract allows `incomplete` only on an ended record
    /// without failure, so the failure goes on the ended answer alone.
    pub fn end_openai_live(
        &self,
        record_id: &str,
        end: OpenaiLiveEnd,
        now_ms: u64,
    ) -> Result<(Record, bool), Refusal> {
        self.usage_transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            openai_live(&mut record)?;
            if record.terminal {
                return Ok(((record, false), false));
            }
            let mut answer = CallEndedAnswer::new(work_id(&record).to_owned(), CallStatus::Ended);
            answer.failure = end.failure;
            record.terminal = true;
            record.admission_failure = end.observation;
            record.usage.finished_at_ms = now_ms;
            record.usage.status = UsageStatus::Ended;
            record.usage.failure = None;
            record.usage.measurements = end.measurements;
            record.usage.incomplete = end.incomplete;
            let binding = openai_live(&mut record)?;
            let attached = binding.attached.is_some();
            binding.ended_answer = Some(answer.clone());
            binding.lease_end_pending = true;
            binding.transcript = None;
            let message = end.message.filter(|_| attached).map(Box::new);
            binding.transcript_pending = message.is_some();
            record.end_message = message;
            remember_end(tx, &record.usage.principal, &answer, now_ms)?;
            save_openai_live(tx, &mut record)?;
            let wrote_usage = if attached {
                let wrote = publish(tx, &mut record, now_ms)?;
                save_openai_live(tx, &mut record)?;
                wrote
            } else {
                false
            };
            Ok(((record, true), wrote_usage))
        })
    }

    pub fn complete_openai_live_duty(
        &self,
        record_id: &str,
        duty: OpenaiLiveDuty,
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if !record.terminal {
                return Err(invalid());
            }
            let binding = openai_live(&mut record)?;
            match duty {
                OpenaiLiveDuty::Hold => binding.hold_id = None,
                OpenaiLiveDuty::LeaseEnd => binding.lease_end_pending = false,
                OpenaiLiveDuty::Transcript => {
                    binding.transcript_pending = false;
                    record.end_message = None;
                }
            }
            save_openai_live(tx, &mut record)?;
            Ok(record)
        })
    }

    /// Changes a running `openai_live` call's progress: its latest usage, a
    /// handled request, the conversation, the phone's camera time, or a spend-hold extension.
    /// An ended call is never changed (`call_id_reuse`).
    pub fn change_openai_live(
        &self,
        record_id: &str,
        change: OpenaiLiveChange<'_>,
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            let budget_id = match &change {
                OpenaiLiveChange::Budget { budget_id, .. } => *budget_id,
                _ => None,
            };
            let binding = openai_live(&mut record)?;
            match change {
                OpenaiLiveChange::Usage(usage) => binding.usage = Some(usage),
                OpenaiLiveChange::Delegation(id) => {
                    if !binding.delegations.iter().any(|handled| handled == id) {
                        if binding.delegations.len() == OPENAI_LIVE_DELEGATIONS_MAX {
                            binding.delegations.remove(0);
                        }
                        binding.delegations.push(id.to_owned());
                    }
                }
                OpenaiLiveChange::Video(video_ms) => binding.video_ms = Some(video_ms),
                OpenaiLiveChange::Transcript(transcript) => binding.transcript = Some(transcript),
                OpenaiLiveChange::Budget { hold_id, .. } => {
                    if let Some(hold_id) = hold_id {
                        if binding.hold_id.is_some() {
                            return Err(invalid());
                        }
                        binding.hold_id = Some(hold_id.clone());
                    }
                }
            }
            if let Some(budget_id) = budget_id {
                record.usage.budget_request_id = Some(budget_id.to_owned());
            }
            save_openai_live(tx, &mut record)?;
            Ok(record)
        })
    }

    pub fn openai_live_binding(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Option<Record>, Refusal> {
        self.transaction(|tx| {
            Ok(lookup(tx, "call", principal, call_id)?
                .filter(|record| matches!(record.work, Work::OpenaiLive(_))))
        })
    }

    /// The protocol of the call recorded under this principal and call id,
    /// terminal or not; `None` when no call record exists.
    pub fn call_protocol(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Option<CallProtocol>, Refusal> {
        self.transaction(|tx| {
            Ok(
                lookup(tx, "call", principal, call_id)?.and_then(|record| match record.work {
                    Work::Call { .. } => Some(CallProtocol::new(RETIRED_PROTOCOL)),
                    Work::Gemini(_) => Some(CallProtocol::GeminiLive),
                    Work::OpenaiLive(_) => Some(CallProtocol::OpenAiLive),
                    Work::Stream { .. } => None,
                }),
            )
        })
    }

    pub fn gemini_binding(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Option<Record>, Refusal> {
        self.transaction(|tx| {
            Ok(lookup(tx, "call", principal, call_id)?
                .filter(|record| matches!(record.work, Work::Gemini(_))))
        })
    }

    pub fn attach_gemini(
        &self,
        record_id: &str,
        attach: CallBinding,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            let admitted_until_ms = record.admission.pin.admission_valid_until_ms;
            let binding = gemini(record)?;
            if now_ms >= binding.unstarted_until_ms(admitted_until_ms) {
                return Err(refuse("token_call_mismatch"));
            }
            if binding.attached.is_some() {
                return Err(refuse("call_id_reuse"));
            }
            if binding.interaction_id.as_deref() != Some(attach.vendor_session_id.as_str()) {
                return Err(refuse("vendor_call_mismatch"));
            }
            binding.attached = Some(Box::new(attach));
            record.admission_served = true;
            record.usage.started_at_ms = now_ms;
            record.usage.finished_at_ms = now_ms;
            Ok(())
        })
    }

    pub fn reserve_gemini_renewal(&self, record_id: &str, now_ms: u64) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            let binding = gemini(record)?;
            binding.renewal_attempt = binding.renewal_attempt.checked_add(1).ok_or_else(storage)?;
            Ok(())
        })
    }

    pub fn record_gemini_mint_failure(
        &self,
        record_id: &str,
        observation: AccountObserveRequest,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            if gemini(record)?.attached.is_none() {
                return Err(invalid());
            }
            record.admission_failure = Some(observation);
            Ok(())
        })
    }

    /// A delayed create reply may add a cancel duty, but cannot move the end.
    pub fn record_gemini_interaction(
        &self,
        record_id: &str,
        interaction_id: String,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            let ended_at = record.terminal.then_some(record.usage.finished_at_ms);
            let binding = gemini(record)?;
            if let Some(known) = &binding.interaction_id {
                return if *known == interaction_id {
                    Ok(())
                } else {
                    Err(invalid())
                };
            }
            if interaction_id.is_empty() {
                return Err(invalid());
            }
            binding.interaction_id = Some(interaction_id);
            binding.cancel = ended_at.map(cancel_from);
            Ok(())
        })
    }

    /// Record even a late mint's revoke duty. The returned terminal flag tells
    /// the caller not to return a pass to the phone in that case.
    pub fn record_gemini_pass(
        &self,
        record_id: &str,
        pass: GeminiPass,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            let binding = gemini(record)?;
            if binding.interaction_id.is_none() {
                return Err(invalid());
            }
            if !binding.passes.contains(&pass) {
                binding.passes.push(pass);
            }
            binding.first_pass_at_ms.get_or_insert(now_ms);
            Ok(())
        })
    }

    /// The first end saves both the tombstone and the obligations. It never writes usage.
    /// Only that caller starts cleanup; recovery reads an already committed end as-is.
    pub fn end_pending_gemini(
        &self,
        record_id: &str,
        reason: GeminiPendingEnd,
        observation: Option<AccountObserveRequest>,
        now_ms: u64,
    ) -> Result<Option<Record>, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if !matches!(record.work, Work::Gemini(_)) {
                return Err(invalid());
            }
            if record.terminal {
                return Ok(None);
            }
            let binding = gemini(&mut record)?;
            if binding.attached.is_some() {
                return Err(invalid());
            }
            binding.end_reason = Some(reason);
            binding.slot_pending = true;
            binding.cancel = binding.interaction_id.as_ref().map(|_| cancel_from(now_ms));
            record.terminal = true;
            record.usage.finished_at_ms = now_ms;
            record.admission_failure = observation;
            let mut answer = CallEndedAnswer::new(work_id(&record).to_owned(), CallStatus::Ended);
            if reason == GeminiPendingEnd::ModuleRestarted {
                answer.failure = Some(restarted_call());
            }
            remember_end(tx, &record.usage.principal, &answer, now_ms)?;
            save_gemini(tx, &mut record, now_ms)?;
            Ok(Some(record))
        })
    }

    pub fn complete_gemini_duty(
        &self,
        record_id: &str,
        duty: GeminiDuty<'_>,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if !record.terminal {
                return Err(invalid());
            }
            if matches!(duty, GeminiDuty::Transcript) {
                record.end_message = None;
            }
            let binding = gemini(record)?;
            match duty {
                GeminiDuty::Revoke(pass) => binding.passes.retain(|entry| entry != pass),
                GeminiDuty::Fork(fork) => {
                    if !record.admission_released {
                        return Err(invalid());
                    }
                    record.forks.retain(|entry| entry != fork);
                }
                GeminiDuty::Hold => binding.hold_id = None,
                GeminiDuty::Slot => binding.slot_pending = false,
                GeminiDuty::Cancel => binding.cancel = None,
                GeminiDuty::Transcript | GeminiDuty::LeaseEnd | GeminiDuty::Purge => {
                    let Some(cleanup) = &mut binding.voice_cleanup else {
                        return Ok(());
                    };
                    match duty {
                        GeminiDuty::Transcript => {
                            cleanup.transcript_pending = false;
                            cleanup.transcript_target = None;
                        }
                        GeminiDuty::LeaseEnd => cleanup.lease_end_pending = false,
                        GeminiDuty::Purge if !cleanup.transcript_pending => {
                            for report in &mut binding.reports {
                                for line in &mut report.transcript {
                                    line.text.clear();
                                }
                            }
                            for reply in &mut binding.replies {
                                reply.text = None;
                            }
                            cleanup.purge_pending = false;
                        }
                        _ => return Err(invalid()),
                    }
                    if !cleanup.transcript_pending
                        && !cleanup.lease_end_pending
                        && !cleanup.purge_pending
                    {
                        binding.voice_cleanup = None;
                    }
                }
            }
            Ok(())
        })
    }

    /// Persist an applied report before acknowledging it. An ended call acknowledges
    /// without inspecting the body, even if its stored text has already been purged.
    pub fn apply_gemini_report(
        &self,
        record_id: &str,
        body: CallReportBody,
        now_ms: u64,
    ) -> Result<bool, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if gemini(&mut record)?.attached.is_none() {
                return Err(refuse("unknown_call"));
            }
            if record.terminal {
                return Ok(false);
            }
            let reports = &mut gemini(&mut record)?.reports;
            if let Some(previous) = reports.iter().find(|report| report.seq == body.seq) {
                return if previous == &body {
                    Ok(false)
                } else {
                    Err(invalid_field("seq"))
                };
            }
            body.validate()
                .map_err(|error| invalid_field(error.field.as_deref().unwrap_or("params")))?;
            reports.push(body);
            save_gemini(tx, &mut record, now_ms)?;
            Ok(true)
        })
    }

    /// Reserve the whole set of unclaimed person lines in a single transaction.
    pub fn claim_gemini_handoff(
        &self,
        record_id: &str,
        now_ms: u64,
    ) -> Result<Option<(String, Vec<String>)>, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(invalid());
            }
            let call_id = record.usage.call_id.clone().ok_or_else(invalid)?;
            let principal = record.usage.principal.clone();
            let binding = gemini(&mut record)?;
            if binding.attached.is_none() {
                return Err(invalid());
            }
            let claimed: HashSet<_> = binding
                .handoffs
                .iter()
                .filter(|send| send.state != GeminiHandOffState::Failed)
                .flat_map(|send| send.line_ids.iter().map(String::as_str))
                .collect();
            let (line_ids, words): (Vec<_>, Vec<_>) = gemini_applied_lines(&binding.reports)
                .filter(|line| {
                    line.speaker == TranscriptSpeaker::Person
                        && !claimed.contains(line.line_id.as_str())
                })
                .map(|line| (line.line_id.clone(), line.text.clone()))
                .unzip();
            if line_ids.is_empty() {
                return Ok(None);
            }
            let send_id = hand_off_send_id(&call_id, &principal, binding.handoffs.len() as u64 + 1);
            binding.handoffs.push(GeminiHandOff {
                send_id: send_id.clone(),
                line_ids,
                attempts: Vec::new(),
                state: GeminiHandOffState::Sending,
            });
            save_gemini(tx, &mut record, now_ms)?;
            Ok(Some((send_id, words)))
        })
    }

    pub fn register_gemini_handoff_attempt(
        &self,
        record_id: &str,
        send_id: &str,
        attempt: GeminiHandOffAttempt,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(invalid());
            }
            let send = handoff(record, send_id)?;
            if send.state != GeminiHandOffState::Sending
                || send
                    .attempts
                    .iter()
                    .any(|entry| entry.send_id == attempt.send_id)
            {
                return Err(invalid());
            }
            send.attempts.push(attempt);
            Ok(())
        })
        .map(drop)
    }

    pub fn observe_gemini_handoff_attempt(
        &self,
        record_id: &str,
        send_id: &str,
        attempt_id: &str,
        failure: Option<&str>,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            let send = handoff(record, send_id)?;
            let attempt = send
                .attempts
                .iter_mut()
                .find(|attempt| attempt.send_id == attempt_id)
                .ok_or_else(invalid)?;
            if let Some(code) = failure {
                attempt.failure = Some(code.to_owned());
                send.state = GeminiHandOffState::Sending;
            } else if attempt.failure.is_none() {
                attempt.accepted = true;
                attempt.on_its_way = false;
                send.state = GeminiHandOffState::Passed;
            }
            Ok(())
        })
        .map(drop)
    }

    /// The runner took the attempt, but the agent's session doesn't have it yet.
    /// The voice counts it as passed on; the end-of-call message doesn't.
    pub fn queue_gemini_handoff_attempt(
        &self,
        record_id: &str,
        send_id: &str,
        attempt_id: &str,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            let send = handoff(record, send_id)?;
            let attempt = send
                .attempts
                .iter_mut()
                .find(|attempt| attempt.send_id == attempt_id)
                .ok_or_else(invalid)?;
            if attempt.failure.is_none() && !attempt.accepted {
                attempt.accepted = true;
                attempt.on_its_way = true;
                send.state = GeminiHandOffState::Passed;
            }
            Ok(())
        })
        .map(drop)
    }

    pub fn finish_gemini_handoff(
        &self,
        record_id: &str,
        send_id: &str,
        state: GeminiHandOffState,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            handoff(record, send_id)?.state = state;
            Ok(())
        })
        .map(drop)
    }

    /// Hold a message of the agent until the voice asks for it. `attempt_id` is
    /// the send it answers. A final answer replaces the request's progress notes
    /// that the voice hasn't been given.
    pub fn hold_gemini_reply(
        &self,
        record_id: &str,
        attempt_id: &str,
        is_final: bool,
        text: String,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(invalid());
            }
            let binding = gemini(record)?;
            let send_id = binding
                .handoffs
                .iter()
                .find(|send| {
                    send.attempts
                        .iter()
                        .any(|entry| entry.send_id == attempt_id)
                })
                .ok_or_else(invalid)?
                .send_id
                .clone();
            if is_final {
                binding.replies.retain(|reply| {
                    reply.is_final || reply.text.is_none() || reply.send_id != send_id
                });
            }
            binding.replies.push(GeminiReply {
                send_id,
                is_final,
                text: Some(text),
            });
            Ok(())
        })
        .map(drop)
    }

    /// Give out held messages, oldest first, as many whole ones as fit into
    /// `max_bytes` when joined by `separator`. They count as given out once this
    /// is committed.
    pub fn take_gemini_replies(
        &self,
        record_id: &str,
        separator: &str,
        max_bytes: usize,
        now_ms: u64,
    ) -> Result<GeminiCheck, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(invalid());
            }
            let binding = gemini(&mut record)?;
            let mut check = GeminiCheck::default();
            for send in &binding.handoffs {
                if send.state == GeminiHandOffState::Failed {
                    // What is held about it says that it never got there.
                    continue;
                }
                let mut replies = binding
                    .replies
                    .iter()
                    .filter(|reply| reply.send_id == send.send_id)
                    .peekable();
                // A message about a request proves that the agent has it.
                let reached = replies.peek().is_some();
                if replies.any(|reply| reply.is_final) {
                    check.answered += 1;
                } else if reached
                    || (send.state != GeminiHandOffState::Unconfirmed
                        && send.frozen_state() == GeminiHandOffState::Passed)
                {
                    check.open += 1;
                } else if send.frozen_state() != GeminiHandOffState::Failed {
                    check.unconfirmed += 1;
                }
            }
            let mut size = 0;
            for reply in &mut binding.replies {
                let Some(text) = &reply.text else { continue };
                let added = text.len() + if size == 0 { 0 } else { separator.len() };
                if size + added > max_bytes {
                    check.more = true;
                    break;
                }
                size += added;
                check.texts.extend(reply.text.take());
            }
            if !check.texts.is_empty() {
                save_gemini(tx, &mut record, now_ms)?;
            }
            Ok(check)
        })
    }

    /// Save the transcript marks before any transcript send. Recovery must use
    /// these same marks if the process stops after the transcript reaches the head.
    pub fn freeze_gemini_handoffs(
        &self,
        record_id: &str,
        mut handoffs: Vec<GeminiHandOff>,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            let cleanup = gemini(record)?.voice_cleanup.as_mut().ok_or_else(invalid)?;
            if !cleanup.transcript_pending {
                return Err(invalid());
            }
            if !cleanup.handoffs_frozen {
                for send in &mut handoffs {
                    let queued = send
                        .accepted_attempt()
                        .is_some_and(|attempt| attempt.on_its_way);
                    send.state = if queued {
                        // Nobody follows it any more, and it may still be refused.
                        GeminiHandOffState::Unconfirmed
                    } else {
                        send.frozen_state()
                    };
                }
                cleanup.handoffs_frozen = true;
                gemini(record)?.handoffs = handoffs;
            }
            Ok(())
        })
    }

    /// Saves an ended call's message before each send, so a restart asks about that
    /// send first. Refused once the message's duty is done.
    pub fn save_end_message(
        &self,
        record_id: &str,
        message: &EndMessage,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            let pending = match &mut record.work {
                Work::OpenaiLive(binding) => binding.transcript_pending,
                Work::Gemini(binding) => binding.voice_cleanup.as_mut().is_some_and(|cleanup| {
                    if let Some(first) = message.sends.first() {
                        cleanup
                            .transcript_target
                            .get_or_insert_with(|| first.target.clone());
                    }
                    cleanup.transcript_pending && cleanup.handoffs_frozen
                }),
                _ => false,
            };
            if !pending {
                return Err(invalid());
            }
            record.end_message = Some(Box::new(message.clone()));
            save_at(tx, &mut record, now_ms)
        })
    }

    /// The caller that commits owns teardown. A lapse may lose to a renewal;
    /// a phone end never reapplies final reports after the first commit.
    /// `read_usage` gets the applied reports and how long the call lasted.
    pub fn end_attached_gemini(
        &self,
        record_id: &str,
        cause: GeminiEnd<'_>,
        now_ms: u64,
        read_usage: impl FnOnce(&[CallReportBody], u64) -> (Vec<Measurement>, bool),
    ) -> Result<Option<(Record, bool)>, Refusal> {
        self.usage_transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            let terminal = record.terminal;
            let bound = record.admission.pin.lease_valid_until_ms;
            let call_ms = now_ms.saturating_sub(record.usage.started_at_ms);
            let binding = gemini(&mut record)?;
            if binding.attached.is_none() {
                return Err(invalid());
            }
            if terminal {
                return Ok((Some((record, false)), false));
            }
            let failure = match cause {
                GeminiEnd::Lapse(_) if now_ms < bound => return Ok((None, false)),
                GeminiEnd::Phone(request) => {
                    request.validate().map_err(|error| {
                        invalid_field(error.field.as_deref().unwrap_or("params"))
                    })?;
                    let mut reports: Vec<_> = request
                        .final_report
                        .iter()
                        .flat_map(|final_report| &final_report.reports)
                        .collect();
                    reports.sort_by_key(|report| report.seq);
                    let mut applied: std::collections::BTreeSet<_> =
                        binding.reports.iter().map(|report| report.seq).collect();
                    for report in reports {
                        if applied.insert(report.seq) {
                            binding.reports.push(report.clone());
                        }
                    }
                    None
                }
                GeminiEnd::Lapse(failure) => failure,
                GeminiEnd::SpendLimit(failure)
                | GeminiEnd::Storage(failure)
                | GeminiEnd::CatalogWithdrawn(failure) => Some(failure),
                GeminiEnd::Silence => None,
                GeminiEnd::Restart => Some(restarted_call()),
            };
            let (measurements, incomplete) = read_usage(&binding.reports, call_ms);
            let mut answer = CallEndedAnswer::new(
                binding
                    .attached
                    .as_ref()
                    .ok_or_else(storage)?
                    .answer
                    .call_id
                    .clone(),
                CallStatus::Ended,
            );
            answer.failure.clone_from(&failure);
            binding.ended_answer = Some(answer.clone());
            binding.slot_pending = true;
            binding.cancel = binding.interaction_id.as_ref().map(|_| cancel_from(now_ms));
            binding.voice_cleanup = Some(GeminiVoiceCleanup {
                transcript_pending: true,
                lease_end_pending: true,
                purge_pending: true,
                handoffs_frozen: false,
                transcript_target: None,
            });
            record.terminal = true;
            record.usage.finished_at_ms = now_ms;
            // The usage contract allows incomplete usage only on ended calls.
            // The terminal answer carries the end failure separately.
            record.usage.status = UsageStatus::Ended;
            record.usage.failure = None;
            record.usage.measurements = measurements;
            record.usage.incomplete = incomplete;
            remember_end(tx, &record.usage.principal, &answer, now_ms)?;
            save_gemini(tx, &mut record, now_ms)?;
            let wrote_usage = publish(tx, &mut record, now_ms)?;
            save_gemini(tx, &mut record, now_ms)?;
            Ok((Some((record, true)), wrote_usage))
        })
    }

    pub fn defer_gemini_cancel(
        &self,
        record_id: &str,
        next_attempt_at_ms: u64,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if let Some(cancel) = &mut gemini(record)?.cancel {
                cancel.next_attempt_at_ms = cancel.next_attempt_at_ms.max(next_attempt_at_ms);
            }
            Ok(())
        })
    }

    fn change_gemini(
        &self,
        record_id: &str,
        now_ms: u64,
        change: impl FnOnce(&mut Record) -> Result<(), Refusal>,
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            change(&mut record)?;
            save_gemini(tx, &mut record, now_ms)?;
            Ok(record)
        })
    }

    pub fn call_ended_answer(
        &self,
        principal: &str,
        call_id: &str,
    ) -> Result<Option<CallEndedAnswer>, Refusal> {
        self.transaction(|tx| ended_answer(tx, principal, call_id))
    }

    pub fn mark_stream_started(&self, record_id: &str) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(refuse("stream_closed"));
            }
            match &mut record.work {
                Work::Stream { started } => *started = true,
                _ => return Err(invalid()),
            }
            save(tx, &record)?;
            Ok(record)
        })
    }

    /// A refused open consumes neither the stream id nor a usage record.
    /// Started streams must use finish_stream instead, retaining their id.
    pub fn discard_stream_setup(&self, principal: &str, stream_id: &str) -> Result<(), Refusal> {
        self.transaction(|tx| {
            if let Some(record) = lookup(tx, "stream", principal, stream_id)? {
                if record.terminal || !matches!(record.work, Work::Stream { started: false }) {
                    return Err(invalid());
                }
                tx.execute(
                    "DELETE FROM realtime_records WHERE record_id=?1",
                    [&record.usage.record_id],
                )
                .map_err(db)?;
            }
            Ok(())
        })
    }

    pub fn finish_stream_setup_with_failure(
        &self,
        record_id: &str,
        observation: AccountObserveRequest,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal || !matches!(record.work, Work::Stream { started: false }) {
                return Err(invalid());
            }
            // A refused open must not reserve the caller's stream id. The
            // cleanup key exceeds the 128-character limit on caller ids.
            tx.execute(
                "UPDATE realtime_records SET work_id=?1 WHERE record_id=?2",
                params![format!("{:>129}{record_id}", "refused-setup:"), record_id],
            )
            .map_err(db)?;
            record.admission_failure = Some(observation);
            finish(tx, &mut record, now_ms)?;
            Ok(record)
        })
    }

    /// Add one vendor usage report, not audio frames or wall-clock estimates.
    /// The caller delivers each report once; equal measurement dimensions sum
    /// exactly as decimals without changing their role, unit, measure or source.
    pub fn record_usage(
        &self,
        record_id: &str,
        measurements: &[Measurement],
    ) -> Result<Record, Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal || matches!(record.work, Work::Stream { started: false }) {
                return Err(refuse("work_not_running"));
            }
            accumulate(&mut record.usage, measurements)?;
            save(tx, &record)?;
            Ok(record)
        })
    }

    /// An owner that recovers during live work can first allow an extension.
    pub fn record_budget_request_id(
        &self,
        record_id: &str,
        budget_id: &str,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal || record.usage.budget_request_id.is_some() {
                return Err(invalid());
            }
            record.usage.budget_request_id = Some(budget_id.into());
            save(tx, &record)
        })
    }

    /// Persist a successful renewal with its ordinal so restart cleanup retains
    /// the original admission id and routing's latest account lease and generation.
    pub fn update_admission(
        &self,
        record_id: &str,
        admission: AccountForAnswer,
        renewal_sequence: u64,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal
                || record.admission.admission.id != admission.admission.id
                || record.admission.account != admission.account
                || renewal_sequence <= record.renewal_sequence
            {
                return Err(invalid());
            }
            record.admission = admission;
            record.renewal_sequence = renewal_sequence;
            save(tx, &record)
        })
    }

    pub fn update_gemini_admission(
        &self,
        record_id: &str,
        admission: AccountForAnswer,
        renewal_sequence: u64,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if gemini(record)?.renewal_attempt != renewal_sequence {
                return Err(invalid());
            }
            // A renewal already on the wire may advance the pin used for finish,
            // but must not reopen an ended call or rewrite its terminal answer or usage.
            if record.admission_release_attempted
                || record.admission_released
                || record.admission.admission.id != admission.admission.id
                || record.admission.account != admission.account
                || renewal_sequence <= record.renewal_sequence
            {
                return Err(invalid());
            }
            record.admission = admission;
            record.renewal_sequence = renewal_sequence;
            Ok(())
        })
    }

    /// An extension can acquire the first hold if the budget service was
    /// unavailable at setup. Transfer it to the record only while the call is active.
    pub fn record_gemini_budget(
        &self,
        record_id: &str,
        budget_id: Option<&str>,
        hold_id: Option<&Hold>,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.change_gemini(record_id, now_ms, |record| {
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            let binding = gemini(record)?;
            if let Some(hold_id) = hold_id {
                if binding.hold_id.is_some() {
                    return Err(invalid());
                }
                binding.hold_id = Some(hold_id.clone());
            }
            if let Some(budget_id) = budget_id {
                record.usage.budget_request_id = Some(budget_id.into());
            }
            Ok(())
        })
        .map(|_| ())
    }

    pub fn finish_stream(
        &self,
        principal: &str,
        stream_id: &str,
        status: UsageStatus,
        failure: Option<Failure>,
        now_ms: u64,
    ) -> Result<Record, Refusal> {
        self.finish_stream_with_observation(principal, stream_id, status, failure, now_ms, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn finish_stream_with_observation(
        &self,
        principal: &str,
        stream_id: &str,
        status: UsageStatus,
        failure: Option<Failure>,
        now_ms: u64,
        observation: Option<AccountObserveRequest>,
    ) -> Result<Record, Refusal> {
        if !matches!(
            status,
            UsageStatus::Done | UsageStatus::Failed | UsageStatus::Cancelled
        ) || (status == UsageStatus::Failed) != failure.is_some()
        {
            return Err(invalid());
        }
        self.usage_transaction(|tx| {
            let mut record = lookup(tx, "stream", principal, stream_id)?
                .ok_or_else(|| refuse("stream_closed"))?;
            let mut wrote_usage = false;
            if !record.terminal {
                record.admission_served = status == UsageStatus::Done;
                record.admission_failure = observation;
                record.usage.status = status;
                record.usage.failure = failure;
                wrote_usage = finish(tx, &mut record, now_ms)?;
            }
            Ok((record, wrote_usage))
        })
    }

    /// Remember the end of a call id with no running call, so that no later token
    /// or attach can use it. An ended call answers what it was first answered.
    pub fn end_call(
        &self,
        principal: &str,
        call_id: &str,
        now_ms: u64,
    ) -> Result<CallEndedAnswer, Refusal> {
        self.transaction(|tx| {
            // The module ends its running calls itself, with their usage.
            if lookup(tx, "call", principal, call_id)?.is_some_and(|record| !record.terminal) {
                return Err(invalid());
            }
            let answer = ended_answer(tx, principal, call_id)?
                .unwrap_or_else(|| CallEndedAnswer::new(call_id.to_owned(), CallStatus::Ended));
            remember_end(tx, principal, &answer, now_ms)?;
            Ok(answer)
        })
    }

    /// Run after usage startup and before routing startup. The returned records
    /// require a bounded release attempt before admitting callers, with failed retries
    /// in the background. A call of the retired protocol ends here with the usage
    /// recorded so far; its forks are ended once its admission is released.
    pub fn recover(&self, now_ms: u64) -> Result<Vec<Record>, Refusal> {
        let cutoff = now_ms.saturating_sub(RETENTION_MS);
        let mut read = 0;
        let pending = self.usage_transaction(|tx| {
            let records = {
                let mut statement = tx
                    .prepare("SELECT kind, body FROM realtime_records ORDER BY record_id")
                    .map_err(db)?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                    })
                    .map_err(db)?;
                let mut records: Vec<Record> = Vec::new();
                for row in rows {
                    let (kind, body) = row.map_err(db)?;
                    match decode(&body) {
                        Ok(record) => records.push(record),
                        // Unreadable legacy streams cannot safely name a routing admission.
                        Err(_) if kind == "stream" => continue,
                        Err(error) => return Err(error),
                    }
                }
                records
            };
            read = records.len();
            let mut pending = Vec::new();
            let mut wrote_usage = false;
            for mut record in records {
                if matches!(record.work, Work::Gemini(_) | Work::OpenaiLive(_)) {
                    // The module owns the end transaction and usage reader of
                    // the calls whose vendor session it created itself.
                    if !record.terminal || record.cleanup_pending {
                        pending.push(record);
                    }
                    continue;
                }
                // Older stream writers cleared cleanup even when release was not acknowledged.
                if record.terminal
                    && matches!(record.work, Work::Stream { .. })
                    && !record.admission_released
                    && !record.cleanup_pending
                {
                    record.admission_release_attempted = true;
                    record.cleanup_pending = true;
                    save(tx, &record)?;
                }
                if !record.terminal {
                    if matches!(record.work, Work::Stream { .. }) {
                        record.usage.status = UsageStatus::Failed;
                        record.usage.failure = Some(Failure::new(
                            "module_restarted".into(),
                            RefusalClass::Transient,
                            "module restarted during stream".into(),
                        ));
                    }
                    wrote_usage |= finish(tx, &mut record, now_ms)?;
                // Older missing entries may have expired rather than failed to publish.
                } else if record.usage.finished_at_ms >= cutoff
                    && has_usage(&record)
                    && publish(tx, &mut record, now_ms)?
                {
                    wrote_usage = true;
                    record.cleanup_pending = true;
                    save(tx, &record)?;
                }
                if record.cleanup_pending {
                    pending.push(record);
                }
            }
            Ok((pending, wrote_usage))
        })?;
        tracing::info!(
            read,
            unfinished = pending.len(),
            "live records read at start-up"
        );
        Ok(pending)
    }

    /// Call only after the admission release has ended. Never clear this mark
    /// merely to replay an answer.
    pub fn clear_cleanup(&self, record_id: &str) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if !record.terminal {
                return Err(invalid());
            }
            if record.admission_failure.is_some()
                && matches!(record.work, Work::Stream { started: false })
            {
                tx.execute(
                    "DELETE FROM realtime_records WHERE record_id=?1",
                    [record_id],
                )
                .map_err(db)?;
                return Ok(());
            }
            record.cleanup_pending = !record.forks.is_empty();
            save(tx, &record)
        })
    }

    /// Persist after a finish attempt; a crash before this write may resend its run_finished event id.
    pub fn mark_admission_release_attempted(&self, record_id: &str) -> Result<(), Refusal> {
        self.mark_release(record_id, None, false)
    }

    pub fn mark_admission_release_attempted_at(
        &self,
        record_id: &str,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.mark_release(record_id, Some(now_ms), false)
    }

    /// Persist after routing acknowledged the stable run_finished event or retries expired.
    /// A failed write leaves recovery free to resend that same event id.
    pub fn mark_admission_released(&self, record_id: &str) -> Result<(), Refusal> {
        self.mark_release(record_id, None, true)
    }

    pub fn mark_admission_released_at(&self, record_id: &str, now_ms: u64) -> Result<(), Refusal> {
        self.mark_release(record_id, Some(now_ms), true)
    }

    fn mark_release(
        &self,
        record_id: &str,
        now_ms: Option<u64>,
        released: bool,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if released {
                record.admission_released = true;
            } else {
                record.admission_release_attempted = true;
            }
            if matches!(record.work, Work::Gemini(_)) {
                return save_gemini(tx, &mut record, now_ms.ok_or_else(invalid)?);
            }
            save(tx, &record)
        })
    }

    /// Keep a fork that replaces the quick-question fork of a running call, before
    /// it is asked anything, so the call's end and a restart end it too. An ended
    /// call takes no more forks (`call_id_reuse`): its caller ends the new one.
    pub fn add_fork(&self, record_id: &str, fork: ForkRecord, now_ms: u64) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            if record.terminal {
                return Err(refuse("call_id_reuse"));
            }
            record.forks.push(fork);
            save_at(tx, &mut record, now_ms)
        })
    }

    /// Forget a fork the runner no longer has.
    pub fn remove_fork(
        &self,
        record_id: &str,
        fork: &ForkRecord,
        now_ms: u64,
    ) -> Result<(), Refusal> {
        self.transaction(|tx| {
            let mut record = by_id(tx, record_id)?;
            record.forks.retain(|entry| entry != fork);
            save_at(tx, &mut record, now_ms)
        })
    }
}

/// What every ended answer of a call says that this module's restart ended.
fn restarted_call() -> Failure {
    Failure::new(
        "module_restarted".into(),
        RefusalClass::Transient,
        "module restarted during call".into(),
    )
}

fn new_record(
    mut usage: UsageRecord,
    admission: AccountForAnswer,
    base_url: String,
    work: Work,
) -> Result<Record, Refusal> {
    if usage.job_id.is_some()
        || usage.charge_basis != ChargeBasis::Vendor
        || !usage.measurements.is_empty()
        || usage.credential_ref.as_deref() != Some(&admission.account.credential_id)
    {
        return Err(invalid());
    }
    // Every realtime credential is a vault media API key (the same rule the job
    // lane applies in `usage::service`). Astrocyte prices a vendor record only
    // when it names how the vendor was paid; without this it stays unpriced.
    usage.auth_method = Some(AuthMethod::ApiKey);
    usage.status = UsageStatus::Cancelled;
    usage.failure = None;
    usage.finished_at_ms = usage.started_at_ms;
    check_usage_record(&usage).map_err(|_| invalid())?;
    Ok(Record {
        usage,
        transcription_usage: None,
        admission,
        base_url,
        renewal_sequence: 0,
        work,
        terminal: false,
        cleanup_pending: false,
        admission_released: false,
        admission_release_attempted: false,
        admission_served: false,
        admission_failure: None,
        forks: Vec::new(),
        end_message: None,
    })
}

fn finish(tx: &Transaction<'_>, record: &mut Record, now_ms: u64) -> Result<bool, Refusal> {
    record.usage.finished_at_ms = now_ms;
    if let Work::Call { ended_answer, .. } = &mut record.work {
        let answer = CallEndedAnswer::new(
            record.usage.call_id.clone().ok_or_else(storage)?,
            CallStatus::Ended,
        );
        record.usage.failure = None;
        record.usage.status = UsageStatus::Ended;
        remember_end(tx, &record.usage.principal, &answer, now_ms)?;
        *ended_answer = Some(answer);
    }
    record.terminal = true;
    record.cleanup_pending = true;
    if let Some(usage) = &mut record.transcription_usage {
        usage.finished_at_ms = now_ms;
        usage.status = UsageStatus::Ended;
        usage.failure = None;
    }
    // Save first so a failing feed insertion proves the entire transition rolls back.
    save(tx, record)?;
    if has_usage(record) {
        let wrote_usage = publish(tx, record, now_ms)?;
        save(tx, record)?;
        return Ok(wrote_usage);
    }
    Ok(false)
}

fn accumulate(usage: &mut UsageRecord, measurements: &[Measurement]) -> Result<(), Refusal> {
    for measurement in measurements {
        check_usage_record(&usage.clone().with_measurements(vec![measurement.clone()]))
            .map_err(|_| invalid())?;
        if let Some(total) = usage.measurements.iter_mut().find(|total| {
            total.role == measurement.role
                && total.unit == measurement.unit
                && total.measure == measurement.measure
                && total.source == measurement.source
        }) {
            total.quantity = add_decimal(&total.quantity, &measurement.quantity)?;
        } else {
            usage.measurements.push(measurement.clone());
        }
    }
    check_usage_record(usage).map_err(|_| invalid())
}

fn publish(tx: &Transaction<'_>, record: &mut Record, now_ms: u64) -> Result<bool, Refusal> {
    let mut records = vec![record.usage.clone()];
    records.extend(record.transcription_usage.clone());
    if matches!(
        record.work,
        Work::Call { .. } | Work::Gemini(_) | Work::OpenaiLive(_)
    ) {
        check_call_usage_records(&records).map_err(|_| invalid())?;
    }
    let mut repaired = false;
    for usage in std::iter::once(&mut record.usage).chain(record.transcription_usage.iter_mut()) {
        if !published(tx, usage)? {
            *usage = insert_record_in_transaction(tx, usage, now_ms)?;
            repaired = true;
        }
    }
    Ok(repaired)
}

pub(super) fn published(tx: &Transaction<'_>, usage: &UsageRecord) -> Result<bool, Refusal> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM usage_entries WHERE record_id=?1)",
        [&usage.record_id],
        |row| row.get(0),
    )
    .map_err(db)
}

fn has_usage(record: &Record) -> bool {
    !matches!(record.work, Work::Stream { started: false })
}

fn kind(record: &Record) -> &'static str {
    match record.work {
        Work::Stream { .. } => "stream",
        Work::Call { .. } | Work::Gemini(_) | Work::OpenaiLive(_) => "call",
    }
}

fn work_id(record: &Record) -> &str {
    record
        .usage
        .stream_id
        .as_deref()
        .or(record.usage.call_id.as_deref())
        .unwrap_or_default()
}

fn insert(tx: &Transaction<'_>, record: &Record) -> Result<(), Refusal> {
    tx.execute(
        "INSERT INTO realtime_records(kind,principal,work_id,record_id,body) VALUES (?1,?2,?3,?4,?5)",
        params![kind(record), record.usage.principal, work_id(record), record.usage.record_id,
            serde_json::to_vec(record).map_err(|_| storage())?],
    ).map_err(db)?;
    Ok(())
}

fn gemini(record: &mut Record) -> Result<&mut GeminiBinding, Refusal> {
    match &mut record.work {
        Work::Gemini(binding) => Ok(binding),
        _ => Err(invalid()),
    }
}

fn openai_live(record: &mut Record) -> Result<&mut OpenaiLiveBinding, Refusal> {
    match &mut record.work {
        Work::OpenaiLive(binding) => Ok(binding),
        _ => Err(invalid()),
    }
}

fn handoff<'a>(record: &'a mut Record, send_id: &str) -> Result<&'a mut GeminiHandOff, Refusal> {
    let terminal = record.terminal;
    let binding = gemini(record)?;
    if terminal
        && !binding
            .voice_cleanup
            .as_ref()
            .is_some_and(|cleanup| cleanup.transcript_pending && !cleanup.handoffs_frozen)
    {
        return Err(invalid());
    }
    binding
        .handoffs
        .iter_mut()
        .find(|send| send.send_id == send_id)
        .ok_or_else(invalid)
}

fn cancel_from(window_start_ms: u64) -> GeminiCancel {
    GeminiCancel {
        window_start_ms,
        next_attempt_at_ms: window_start_ms,
    }
}

fn save_gemini(tx: &Transaction<'_>, record: &mut Record, now_ms: u64) -> Result<(), Refusal> {
    let binding = gemini(record)?;
    binding
        .passes
        .retain(|pass| pass.vendor_expires_at_ms > now_ms);
    let duties = !binding.passes.is_empty()
        || binding.hold_id.is_some()
        || binding.cancel.is_some()
        || binding.slot_pending
        || binding.voice_cleanup.is_some();
    record.cleanup_pending =
        record.terminal && (duties || !record.admission_released || !record.forks.is_empty());
    write(tx, record)
}

fn save(tx: &Transaction<'_>, record: &Record) -> Result<(), Refusal> {
    // Gemini writes must carry a clock value so they cannot retain expired secrets.
    if matches!(record.work, Work::Gemini(_)) {
        return Err(invalid());
    }
    if matches!(record.work, Work::OpenaiLive(_)) {
        return save_openai_live(tx, &mut record.clone());
    }
    write(tx, record)
}

/// Like [`save`], also for a Gemini call, whose writes need the time.
fn save_at(tx: &Transaction<'_>, record: &mut Record, now_ms: u64) -> Result<(), Refusal> {
    match record.work {
        Work::Gemini(_) => save_gemini(tx, record, now_ms),
        _ => save(tx, record),
    }
}

/// An ended call keeps its cleanup mark until every teardown step is done,
/// whichever write finishes the last one.
fn save_openai_live(tx: &Transaction<'_>, record: &mut Record) -> Result<(), Refusal> {
    let binding = openai_live(record)?;
    let duties =
        binding.hold_id.is_some() || binding.lease_end_pending || binding.transcript_pending;
    record.cleanup_pending =
        record.terminal && (duties || !record.admission_released || !record.forks.is_empty());
    write(tx, record)
}

fn write(tx: &Transaction<'_>, record: &Record) -> Result<(), Refusal> {
    tx.execute(
        "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
        params![
            serde_json::to_vec(record).map_err(|_| storage())?,
            record.usage.record_id
        ],
    )
    .map_err(db)?;
    Ok(())
}

fn lookup(
    tx: &Transaction<'_>,
    kind: &str,
    principal: &str,
    id: &str,
) -> Result<Option<Record>, Refusal> {
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT body FROM realtime_records WHERE kind=?1 AND principal=?2 AND work_id=?3",
            params![kind, principal, id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db)?;
    bytes.map(|bytes| decode(&bytes)).transpose()
}

fn by_id(tx: &Transaction<'_>, record_id: &str) -> Result<Record, Refusal> {
    let bytes: Vec<u8> = tx
        .query_row(
            "SELECT body FROM realtime_records WHERE record_id=?1",
            [record_id],
            |row| row.get(0),
        )
        .map_err(db)?;
    decode(&bytes)
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Refusal> {
    serde_json::from_slice(bytes).map_err(|_| storage())
}

fn ended_answer(
    tx: &Transaction<'_>,
    principal: &str,
    call_id: &str,
) -> Result<Option<CallEndedAnswer>, Refusal> {
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT answer FROM realtime_ended_calls WHERE principal=?1 AND call_id=?2",
            params![principal, call_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(db)?;
    bytes.map(|bytes| decode(&bytes)).transpose()
}

fn remember_end(
    tx: &Transaction<'_>,
    principal: &str,
    answer: &CallEndedAnswer,
    now_ms: u64,
) -> Result<(), Refusal> {
    tx.execute(
        "INSERT OR IGNORE INTO realtime_ended_calls(principal,call_id,answer,ended_at_ms) VALUES (?1,?2,?3,?4)",
        params![principal, answer.call_id, serde_json::to_vec(answer).map_err(|_| storage())?,
            i64::try_from(now_ms).map_err(|_| storage())?],
    ).map_err(db)?;
    Ok(())
}

fn add_decimal(left: &str, right: &str) -> Result<String, Refusal> {
    fn parts(value: &str) -> (i128, u32) {
        let scale = value
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.len() as u32);
        // Both operands have passed the contract's decimal validator.
        (
            value.replace('.', "").parse().expect("validated decimal"),
            scale,
        )
    }
    let (left, ls) = parts(left);
    let (right, rs) = parts(right);
    let mut scale = ls.max(rs);
    let mut sum = left * 10_i128.pow(scale - ls) + right * 10_i128.pow(scale - rs);
    while sum > i64::MAX as i128 && scale > 0 && sum % 10 == 0 {
        sum /= 10;
        scale -= 1;
    }
    let coefficient = i64::try_from(sum).map_err(|_| invalid())?;
    if scale == 0 {
        return Ok(coefficient.to_string());
    }
    let digits = format!("{:0width$}", coefficient, width = scale as usize + 1);
    let at = digits.len() - scale as usize;
    Ok(format!("{}.{}", &digits[..at], &digits[at..]))
}

fn invalid() -> Refusal {
    refuse("invalid_usage_record")
}

fn invalid_field(field: &str) -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "invalid call report".into(),
        RefusalDetail::new(RefusalClass::Permanent).with_members(std::collections::BTreeMap::from(
            [("field".into(), field.into())],
        )),
    )
}

fn refuse(code: &str) -> Refusal {
    Refusal::new(
        code.into(),
        code.into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

pub(super) fn db(error: rusqlite::Error) -> Refusal {
    crate::store::sqlite_refusal(storage(), &error)
}

pub(super) fn storage() -> Refusal {
    Refusal::new(
        "storage_unavailable".into(),
        "realtime store unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient),
    )
}
