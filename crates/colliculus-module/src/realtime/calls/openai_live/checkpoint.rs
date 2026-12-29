//! Conversation checkpoints share the call's record with usage and teardown.

use super::{end::EndTranscript, lines::Lines, Calls, LiveCall};
use crate::realtime::calls::{storage, transcript::Mark};
use colliculus_core::realtime::{OpenaiLiveChange, OpenaiLiveTranscript};
use cortexkit_role_media::errors::Refusal;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
pub(super) struct Checkpoint {
    state: Mutex<State>,
    /// Only blocking tasks take this lock. The state lock never covers I/O,
    /// and a newer snapshot cannot reach the store before an older one.
    writer: Mutex<()>,
    warned: AtomicBool,
}

#[derive(Default)]
struct State {
    lines: Lines,
    marks: HashMap<String, Mark>,
    passed_on: BTreeMap<u64, String>,
    revision: u64,
    saved: u64,
}

pub(super) enum Progress {
    BeforeSend,
    Accepted { send_id: String, arrived: bool },
    Failed,
}

impl Checkpoint {
    pub(super) fn heard(&self, voice: bool, event: &Value) -> Option<bool> {
        let mut state = self.state.lock().unwrap();
        let switched = state.lines.heard(voice, event)?;
        state.revision += 1;
        Some(switched)
    }

    pub(super) fn claim(&self, id: &str, offset_ms: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        if !state.lines.claim(id, offset_ms) {
            return false;
        }
        state.revision += 1;
        true
    }

    pub(super) fn passed(&self, id: &str) -> bool {
        self.state.lock().unwrap().marks.get(id) == Some(&Mark::Passed)
    }

    pub(super) fn end_transcript(&self) -> Option<EndTranscript> {
        let state = self.state.lock().unwrap();
        state
            .lines
            .end_transcript(&state.marks, &state.passed_on, "")
    }

    pub(super) fn save_words(
        service: Arc<Calls>,
        live: Arc<LiveCall>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::task::spawn_blocking(move || {
            let checkpoint = &live.checkpoint;
            let _writer = checkpoint.writer.lock().unwrap();
            let _ = checkpoint.save(&service, &live, None);
        })
    }

    pub(super) async fn save_progress(
        service: Arc<Calls>,
        live: Arc<LiveCall>,
        id: String,
        number: u64,
        progress: Progress,
    ) -> Result<(), Refusal> {
        let checkpoint = &live.checkpoint;
        let before_send = match progress {
            // A failed write must not leave an unsent hand-off marked as
            // in flight, either in memory or in a later checkpoint.
            Progress::BeforeSend => Some(id),
            progress => {
                // The live end uses the answer as soon as it arrives, even
                // if the checkpoint still has to wait for the store.
                if !checkpoint.state.lock().unwrap().note(&id, number, progress) {
                    return Ok(());
                }
                None
            }
        };
        tokio::task::spawn_blocking(move || {
            let checkpoint = &live.checkpoint;
            let _writer = checkpoint.writer.lock().unwrap();
            checkpoint.save(&service, &live, before_send.as_deref())
        })
        .await
        .map_err(|_| storage())?
    }

    /// Called only by the checkpoint writer, with no state lock held.
    fn save(
        &self,
        service: &Calls,
        live: &LiveCall,
        before_send: Option<&str>,
    ) -> Result<(), Refusal> {
        let (revision, mut snapshot) = {
            let state = self.state.lock().unwrap();
            if state.saved == state.revision && before_send.is_none() {
                return Ok(());
            }
            (state.revision, state.snapshot())
        };
        if let Some(id) = before_send {
            snapshot
                .marks
                .insert(id.to_owned(), Mark::NotConfirmed.into());
        } else if snapshot.lines.is_empty() && snapshot.marks.is_empty() {
            return Ok(());
        }
        match service
            .store
            .change_openai_live(&live.record_id, OpenaiLiveChange::Transcript(snapshot))
        {
            Ok(_) => {
                let mut state = self.state.lock().unwrap();
                state.saved = revision;
                if let Some(id) = before_send {
                    state.set_mark(id, Mark::NotConfirmed);
                }
                Ok(())
            }
            Err(error) => {
                if error.code != "call_id_reuse" && !self.warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(call_id = live.call_id, code = %error.code, "GPT-Live conversation not saved");
                }
                Err(error)
            }
        }
    }
}

impl State {
    fn snapshot(&self) -> OpenaiLiveTranscript {
        self.lines.checkpoint(&self.marks, &self.passed_on)
    }

    fn note(&mut self, id: &str, number: u64, progress: Progress) -> bool {
        let changed = match progress {
            Progress::Accepted { send_id, arrived } => {
                let newly_passed = arrived && self.set_mark(id, Mark::Passed);
                let new_send = self.passed_on.get(&number) != Some(&send_id);
                if new_send {
                    self.passed_on.insert(number, send_id);
                }
                newly_passed || new_send
            }
            Progress::Failed => {
                let newly_failed =
                    self.marks.contains_key(id) && self.set_mark(id, Mark::NotPassed);
                self.passed_on.remove(&number).is_some() || newly_failed
            }
            Progress::BeforeSend => unreachable!(),
        };
        self.revision += u64::from(changed);
        changed
    }

    fn set_mark(&mut self, id: &str, mark: Mark) -> bool {
        if self.marks.get(id) == Some(&mark) {
            return false;
        }
        self.marks.insert(id.to_owned(), mark);
        true
    }
}
