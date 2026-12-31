use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_agent_orchestrator::{
    ops::{AWAITED_WORK_CANCEL, AWAITED_WORK_FINISH, AWAITED_WORK_SYNC},
    params::{CancelParams, FinishParams, Outcome, SyncParams},
    replies::{ItemReply, ItemState, SyncReply},
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::{timeout_at, Instant};

use super::{
    admission::{instance, peer_call, MediaTools},
    codes::Code,
    output::Output,
    scope::{refusal, ScopeError},
    store::{PositionOutcome, Status, Task},
    MediaKind,
};
use crate::peers::{PeerError, PeerTransport};
use colliculus_core::{
    budget::{ReleaseUse, Unanswered},
    objects::ObjectService,
};

const TERMINAL_RESEND_INTERVAL: u64 = 30_000;
const RELEASE_RETRY_MS: u64 = 30_000;
const TERMINAL_RESEND_MAX: u64 = 24 * 60 * 60 * 1000;
const INLINE_MAX: u64 = 2 * 1024 * 1024;

pub(super) fn deadline(task: &Task) -> u64 {
    task.terminal_at_ms
        .unwrap_or_default()
        .saturating_add(TERMINAL_RESEND_MAX)
}

pub(super) fn due(task: &Task) -> Option<u64> {
    if !task.effect_done() {
        Some(
            task.run
                .next_effect_at_ms
                .unwrap_or_default()
                .min(deadline(task)),
        )
    } else if task.settled_at_ms.is_none()
        && release_due(task).is_none()
        && withdraw_due(task).is_none()
    {
        Some(0)
    } else {
        None
    }
}

pub(super) fn release_due(task: &Task) -> Option<u64> {
    (task.hold_id.is_some() && !task.release_sent)
        .then(|| task.run.next_release_at_ms.unwrap_or_default())
}

pub(super) fn withdraw_due(task: &Task) -> Option<u64> {
    task.run
        .withdraw_card
        .then(|| task.run.next_withdraw_at_ms.unwrap_or_default())
}

pub(super) fn abandon(task: &mut Task, code: &str) {
    tracing::warn!(task_id = task.id, code, "media terminal effect abandoned");
    task.run.effect_abandoned = true;
}

fn title(kind: MediaKind, position: usize, count: u64) -> String {
    let (one, _) = nouns(kind);
    if count > 1 {
        format!("{one} {} of {count}", position + 1)
    } else {
        one.into()
    }
}

fn nouns(kind: MediaKind) -> (&'static str, &'static str) {
    match kind {
        MediaKind::Image => ("Image", "images"),
        MediaKind::Video => ("Video", "videos"),
        MediaKind::Speech => ("Speech", "speech clips"),
        MediaKind::Transcription => ("Transcript", "transcripts"),
    }
}

fn finish_params(task: &Task) -> FinishParams {
    if task.status == Status::Succeeded {
        let ids = task.artifact_ids();
        let noun = match (task.kind, ids.len()) {
            (MediaKind::Image, 1) => "image",
            (MediaKind::Video, 1) => "video",
            (MediaKind::Speech, 1) => "speech clip",
            (MediaKind::Transcription, 1) => "transcript",
            (kind, _) => nouns(kind).1,
        };
        let mut summary = format!("Made {} {noun}: {}", ids.len(), ids.join(", "));
        if let Some(first) = task.failures().next() {
            summary.push_str(&format!(
                "; {} failed ({})",
                task.failures().count(),
                first.0
            ));
        }
        FinishParams::new(instance(), &task.id, Outcome::Done, summary)
    } else {
        let (code, message) = task
            .failure_reason()
            .unwrap_or((Code::EngineFailed.as_str(), Code::EngineFailed.message()));
        let mut summary = format!("{code}: {message}");
        let ids = task.artifact_ids();
        if !ids.is_empty() {
            // These exist and are paid for. The agent that reads this must know,
            // or it orders them again.
            summary.push_str(&format!(" Already made: {}", ids.join(", ")));
        }
        FinishParams::new(instance(), &task.id, Outcome::Failed, summary)
    }
}

impl MediaTools {
    pub(super) async fn sync(
        &self,
        peer: &dyn PeerTransport,
        deadline_at: Instant,
    ) -> Result<(), PeerError> {
        let mut synced = timeout_at(deadline_at, self.synced.lock())
            .await
            .map_err(|_| PeerError::Unavailable)?;
        if !*synced {
            let now = self.clock.now_ms();
            // The chat's awaited-work item may already be open while its order's
            // row is still hidden. Read admissions first: one that left the set
            // already has a visible row or was aborted. A later admission has to
            // wait for this sync before it can open its item.
            let mut open: std::collections::BTreeSet<_> =
                self.checking.lock().unwrap().iter().cloned().collect();
            open.extend(
                self.tasks
                    .all()
                    .map_err(|_| PeerError::Unavailable)?
                    .into_iter()
                    .filter(|task| {
                        task.status.visible()
                            && !task.run.gone
                            && !task.effect_done()
                            && (!task.status.terminal() || now < deadline(task))
                    })
                    .map(|task| task.id),
            );
            let params = SyncParams::new(instance(), open.into_iter().collect());
            params.validate().map_err(|_| PeerError::InvalidReply)?;
            let _: SyncReply = peer_call(peer, AWAITED_WORK_SYNC, params, deadline_at).await?;
            *synced = true;
        }
        Ok(())
    }

    pub(super) async fn send_internal_cancel(&self, task: &mut Task) -> bool {
        let params = CancelParams::new(instance(), &task.id);
        match self
            .awaited_call::<ItemReply>(task, AWAITED_WORK_CANCEL, params)
            .await
        {
            Ok(reply) => reply.item.key == task.id && reply.item.state.is_ended(),
            Err(ScopeError::Gone) => true,
            Err(ScopeError::Peer(error)) => final_refusal(&error).is_some(),
            Err(_) => false,
        }
    }

    // Called with the task's side effects serialized. The hold is released
    // independently of the effect acknowledgement so neither can strand the other.
    pub(super) async fn settle_terminal(&self, task: &mut Task) -> Result<(), Code> {
        self.withdraw_card(task).await?;
        self.release_hold(task).await?;
        let now = self.clock.now_ms();
        let expires = deadline(task);
        if !task.effect_done() && now >= expires {
            abandon(task, "terminal_resend_expired");
        } else if !task.effect_done() && task.run.next_effect_at_ms.is_none_or(|due| now >= due) {
            let (expected, result) = match task.status {
                Status::Cancelled => {
                    let params = CancelParams::new(instance(), &task.id);
                    (
                        ItemState::Cancelled,
                        self.awaited_call_before(task, AWAITED_WORK_CANCEL, params, expires)
                            .await,
                    )
                }
                status => {
                    let params = finish_params(task);
                    params.validate().map_err(|_| Code::TaskUnavailable)?;
                    let expected = if status == Status::Succeeded {
                        ItemState::Done
                    } else {
                        ItemState::Failed
                    };
                    (
                        expected,
                        self.awaited_call_before::<ItemReply>(
                            task,
                            AWAITED_WORK_FINISH,
                            params,
                            expires,
                        )
                        .await,
                    )
                }
            };
            match result {
                Ok(reply) if reply.item.key == task.id && reply.item.state == expected => {
                    task.effect_acknowledged = true
                }
                Ok(reply) if reply.item.key == task.id && reply.item.state.is_ended() => {
                    abandon(task, "closed_item")
                }
                Err(ScopeError::Gone) => abandon(task, "scope_unavailable"),
                Err(ScopeError::Store(code)) => return Err(code),
                Err(ScopeError::Peer(ref error)) if final_refusal(error).is_some() => {
                    abandon(task, final_refusal(error).unwrap_or_default());
                }
                _ if self.clock.now_ms() >= expires => abandon(task, "terminal_resend_expired"),
                _ => {
                    task.run.next_effect_at_ms =
                        Some(self.clock.now_ms().saturating_add(TERMINAL_RESEND_INTERVAL))
                }
            }
        }
        task.settle(self.clock.now_ms());
        self.save_task(task)
    }

    /// Takes back the approval card of a task that ended without its answer.
    /// The Tracker ignores a card that is already answered or gone, so asking
    /// again after a lost reply is safe.
    pub(super) async fn withdraw_card(&self, task: &mut Task) -> Result<(), Code> {
        let now = self.clock.now_ms();
        if withdraw_due(task).is_some_and(|due| due <= now) {
            let approval = colliculus_core::budget::OwnedId {
                owner: task.approval_owner().into(),
                id: task.id.clone(),
            };
            let done = match self.budget.withdraw(&approval).await {
                Ok(_) | Err(Unanswered::Refused { .. } | Unanswered::OtherOwner) => true,
                // By then the card has expired by itself.
                Err(_) => now >= deadline(task),
            };
            task.run.withdraw_card = !done;
            task.run.next_withdraw_at_ms =
                (!done).then(|| self.clock.now_ms().saturating_add(RELEASE_RETRY_MS));
            self.save_task(task)?;
        }
        Ok(())
    }

    pub(super) async fn release_hold(&self, task: &mut Task) -> Result<(), Code> {
        if release_due(task).is_some_and(|due| due <= self.clock.now_ms()) {
            let hold = task.hold_id.as_ref().ok_or(Code::TaskUnavailable)?;
            // A successful reply for an unknown hold also ends retries: there
            // is no reservation left for this module to release.
            task.release_sent = match self.budget.release(hold, self.release_use(task)).await {
                Ok(_) => true,
                Err(Unanswered::OtherOwner) => {
                    task.hold_id = None;
                    true
                }
                Err(_) => false,
            };
            task.run.next_release_at_ms =
                (!task.release_sent).then(|| self.clock.now_ms().saturating_add(RELEASE_RETRY_MS));
            self.save_task(task)?;
        }
        Ok(())
    }

    fn release_use(&self, task: &Task) -> ReleaseUse {
        if self.restored_old_copy.load(Ordering::Acquire)
            || task.run.gone
            || task.status == Status::Succeeded
        {
            return ReleaseUse::MayHaveBeenSent;
        }
        // Positions are saved before any job is submitted. Losing the scope can
        // erase them; an old copy can be missing work done after it was saved.
        if task.run.checked.is_none()
            || self.lane.as_ref().is_some_and(|lane| {
                task.positions().iter().all(|position| {
                    // Recorded outcomes can outlive their job rows. A replacement
                    // position id is only assigned when the previous job was unsent.
                    position.outcome.is_none()
                        && lane
                            .jobs
                            .tool_job_never_dispatched(position.client_job_id)
                            .unwrap_or(false)
                })
            })
        {
            ReleaseUse::NothingSent
        } else {
            ReleaseUse::MayHaveBeenSent
        }
    }

    pub(super) async fn deliver_output(
        &self,
        task: &mut Task,
        index: usize,
        output: &Output,
        objects: &dyn ObjectService,
    ) -> Result<(), ScopeError> {
        // All calls for one file go over one route.
        let mut route = None;
        let mut pieces = output.pieces(objects);
        let inline = output.bytes <= INLINE_MAX;
        let mut create = json!({"kind":"file", "title":title(task.kind, index, task.count),
            "mime":output.mime});
        if inline {
            let bytes = pieces.next(INLINE_MAX).await?;
            create["bytes_b64"] = json!(STANDARD.encode(bytes.unwrap_or_default()));
        } else {
            create["size"] = json!(output.bytes);
        }
        let created: Created = self
            .artifact_call(&mut route, task, "artifact.create", create)
            .await?;
        let id = created.artifact_id;
        if !valid_id(&id) {
            return Err(ScopeError::Artifact);
        }
        self.position_mut(task, index)
            .map_err(ScopeError::Store)?
            .created = Some(id.clone());
        self.save_task(task).map_err(ScopeError::Store)?;

        if inline {
            if !created.sealed {
                return Err(ScopeError::Artifact);
            }
        } else {
            let chunk = created
                .chunk_bytes
                .filter(|n| (1..=INLINE_MAX).contains(n))
                .ok_or(ScopeError::Artifact)?;
            let mut offset = 0;
            while let Some(bytes) = pieces.next(chunk).await? {
                let ack: Appended = self
                    .artifact_call(
                        &mut route,
                        task,
                        "artifact.append",
                        json!({
                            "artifact_id": id, "offset": offset, "bytes_b64": STANDARD.encode(&bytes)
                        }),
                    )
                    .await?;
                if ack.landed_offset != offset {
                    return Err(ScopeError::Artifact);
                }
                offset += bytes.len() as u64;
            }
            let seal: Created = self
                .artifact_call(&mut route, task, "artifact.seal", json!({"artifact_id":id}))
                .await?;
            if !seal.sealed || seal.artifact_id != id {
                return Err(ScopeError::Artifact);
            }
        }
        let pos = self.position_mut(task, index).map_err(ScopeError::Store)?;
        pos.outcome = Some(PositionOutcome::Sealed(id));
        pos.delivery_retry = None;
        self.save_task(task).map_err(ScopeError::Store)
    }

    async fn artifact_call<T: DeserializeOwned>(
        &self,
        route: &mut Option<Arc<dyn PeerTransport>>,
        task: &mut Task,
        method: &str,
        params: Value,
    ) -> Result<T, ScopeError> {
        self.scoped_over(route, task, "prefrontal", |peer, deadline| {
            let params = params.clone();
            async move {
                peer_call::<Envelope<T>>(&*peer, method, params, deadline)
                    .await
                    .map(|response| response.result)
            }
        })
        .await
    }
}

fn final_refusal(error: &PeerError) -> Option<&'static str> {
    match refusal(error) {
        Some("unknown_key") => Some("unknown_key"),
        Some("closed_item" | "item_closed" | "already_closed") => Some("closed_item"),
        Some("agent_removed" | "unknown_agent") => Some("agent_removed"),
        _ => None,
    }
}

fn valid_id(id: &str) -> bool {
    id.len() == 20
        && id.strip_prefix("art_").is_some_and(|suffix| {
            suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Deserialize)]
struct Created {
    artifact_id: String,
    #[serde(default)]
    sealed: bool,
    chunk_bytes: Option<u64>,
}

#[derive(Deserialize)]
struct Appended {
    landed_offset: u64,
}
