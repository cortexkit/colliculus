use std::collections::{BTreeMap, BTreeSet, VecDeque};

use cortexkit_role_media::{
    streams::{Segment, StreamEvent},
    usage::Measurement,
    MESSAGE_MAX,
};
use serde_json::Value;

use super::{common, failure, usage, EngineFailure, Outcome, StreamUpdate};

#[derive(Default)]
struct Item {
    partial: String,
    last_partial: String,
    final_text: Option<String>,
}

/// Where the audio stands that was sent to the provider.
#[derive(Default, PartialEq)]
pub(super) enum Input {
    /// Nothing was sent yet, so there is nothing to commit.
    #[default]
    Unused,
    Open,
    /// The caller ended the input. Whether some of its audio still waits in the
    /// provider's buffer can't be known here: a commit that the provider makes at
    /// a pause may cross later audio on its way. So a commit has to be sent now,
    /// and again for each one that the provider confirms.
    CommitDue,
    /// A commit was sent and the provider hasn't answered it yet.
    Committing,
    /// The provider has no audio left that isn't in an item.
    Empty,
}

/// Names the commits at the end of the input in the provider's error replies.
pub(super) const COMMIT_ID: &str = "end_of_input";
/// The event id of the audio we send. The provider's error replies name it, so an
/// error about audio isn't taken for the answer to a commit.
pub(super) const AUDIO_ID: &str = "audio";

#[derive(Default)]
pub(super) struct State {
    pub input: Input,
    pub segments: Vec<Segment>,
    pub measurements: Vec<Measurement>,
    pub failure: Option<EngineFailure>,
    items: BTreeMap<String, Item>,
    order: VecDeque<String>,
    owed: BTreeSet<String>,
    completed: BTreeSet<(String, u64)>,
    responses: BTreeSet<String>,
    next_segment: u64,
}

impl State {
    pub fn drained(&self) -> bool {
        self.input == Input::Empty && self.owed.is_empty()
    }

    fn item(&mut self, id: &str) -> &mut Item {
        if !self.items.contains_key(id) {
            self.order.push_back(id.into());
        }
        self.items.entry(id.into()).or_default()
    }

    pub fn ingest(
        &mut self,
        frame: Value,
        updates: &mut VecDeque<StreamUpdate>,
    ) -> Result<(), EngineFailure> {
        let event = frame["type"]
            .as_str()
            .ok_or_else(|| failure(Outcome::MalformedReply, None))?;
        match event {
            "input_audio_buffer.committed" => {
                let id = item_id(&frame)?;
                if self.input == Input::Committing {
                    self.input = Input::CommitDue;
                }
                if !self.completed.iter().any(|(item, _)| item == id) {
                    self.owed.insert(id.into());
                    self.item(id);
                }
            }
            "conversation.item.input_audio_transcription.delta" => {
                let id = item_id(&frame)?;
                let index = content_index(&frame)?;
                if self.completed.contains(&(id.into(), index)) {
                    return Ok(());
                }
                let delta = frame["delta"]
                    .as_str()
                    .ok_or_else(|| failure(Outcome::MalformedReply, None))?;
                self.owed.insert(id.into());
                let draft = &mut self.item(id).partial;
                // No listener gets a draft this long, so a provider that goes on
                // with it would only use up memory.
                if draft.len() + delta.len() > MESSAGE_MAX {
                    return Err(failure(Outcome::MalformedReply, None));
                }
                draft.push_str(delta);
                self.flush(updates)?;
            }
            "conversation.item.input_audio_transcription.completed" => {
                let id = item_id(&frame)?;
                let index = content_index(&frame)?;
                let transcript = frame["transcript"]
                    .as_str()
                    .ok_or_else(|| failure(Outcome::MalformedReply, None))?;
                if !self.completed.insert((id.into(), index)) {
                    return Ok(());
                }
                self.owed.remove(id);
                let measurements = usage::transcription(&frame["usage"], id);
                usage::accumulate(&mut self.measurements, &measurements)?;
                if !measurements.is_empty() {
                    updates.push_back(StreamUpdate::Usage(measurements));
                }
                self.item(id).final_text = Some(transcript.into());
                self.flush(updates)?;
            }
            "conversation.item.input_audio_transcription.failed" => {
                return Err(super::event_failure(common::provider_code(
                    frame.pointer("/error/code"),
                )));
            }
            "response.done" => {
                let response = &frame["response"];
                let id = response["id"]
                    .as_str()
                    .ok_or_else(|| failure(Outcome::MalformedReply, None))?;
                if self.responses.insert(id.into()) {
                    let measurements = usage::response(&response["usage"], id);
                    usage::accumulate(&mut self.measurements, &measurements)?;
                    if !measurements.is_empty() {
                        updates.push_back(StreamUpdate::Usage(measurements));
                    }
                }
            }
            "error" => {
                let error = &frame["error"];
                let code = common::provider_code(error.get("code"));
                // The provider refuses a commit of an empty buffer. No code for
                // that is documented, and it may leave out which event it means.
                // It is a fault of the request, though; one of the provider's own
                // says nothing about the buffer, which may still hold the last words.
                let answers_commit = match error["event_id"].as_str() {
                    Some(id) => id == COMMIT_ID,
                    None => error["type"] == "invalid_request_error",
                };
                if matches!(self.input, Input::Unused | Input::Open)
                    || !answers_commit
                    || super::super::realtime_error_outcome(code.as_deref()).is_some()
                {
                    return Err(super::event_failure(code));
                }
                // A refused commit opens no item, but the items from before it are
                // still owed. Several answers can come, because we send one more
                // commit for each that the provider makes at a pause by itself.
                self.input = Input::Empty;
            }
            _ => {}
        }
        Ok(())
    }

    fn flush(&mut self, updates: &mut VecDeque<StreamUpdate>) -> Result<(), EngineFailure> {
        // Completion can arrive out of turn. Preserve vendor item order before
        // the provider applies its event budget and assigns wire segment numbers.
        while let Some(id) = self.order.front() {
            let item = self.items.get_mut(id).expect("ordered item exists");
            let Some(final_text) = item.final_text.take() else {
                if item.partial != item.last_partial {
                    let event = StreamEvent::partial(self.next_segment, item.partial.clone());
                    updates.push_back(StreamUpdate::Event(event));
                    item.last_partial.clone_from(&item.partial);
                }
                break;
            };
            let segment = Segment::new(self.next_segment, final_text, vec![]);
            updates.push_back(StreamUpdate::Event(StreamEvent::final_segment(
                segment.clone(),
            )));
            if !segment.text.trim().is_empty() {
                self.segments.push(segment);
            }
            self.next_segment += 1;
            let id = self.order.pop_front().expect("ordered item exists");
            self.items.remove(&id);
        }
        Ok(())
    }
}

fn item_id(frame: &Value) -> Result<&str, EngineFailure> {
    frame["item_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| failure(Outcome::MalformedReply, None))
}

fn content_index(frame: &Value) -> Result<u64, EngineFailure> {
    common::quantity(&frame["content_index"])
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| failure(Outcome::MalformedReply, None))
}
