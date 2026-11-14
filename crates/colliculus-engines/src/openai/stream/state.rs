use std::collections::{BTreeMap, BTreeSet, VecDeque};

use cortexkit_role_media::{
    streams::{Segment, StreamEvent},
    usage::Measurement,
};
use serde_json::Value;

use super::{common, failure, text, usage, EngineFailure, Outcome, StreamUpdate};

#[derive(Default)]
struct Item {
    partial: String,
    last_partial: String,
    final_text: Option<String>,
}

#[derive(Default)]
pub(super) struct State {
    pub dirty: bool,
    pub awaiting_commit: bool,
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
        !self.awaiting_commit && self.owed.is_empty()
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
                self.dirty = false;
                self.awaiting_commit = false;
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
                self.item(id).partial.push_str(delta);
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
                return Err(failure(
                    Outcome::Refused,
                    common::provider_code(frame.pointer("/error/code")),
                ));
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
            "error" if self.awaiting_commit => {
                // The rejected end commit opened no item. Earlier committed items are still owed.
                self.awaiting_commit = false;
            }
            "error" => {
                return Err(failure(
                    Outcome::Refused,
                    common::provider_code(frame.pointer("/error/code")),
                ))
            }
            _ => {}
        }
        Ok(())
    }

    fn flush(&mut self, updates: &mut VecDeque<StreamUpdate>) -> Result<(), EngineFailure> {
        // Completion can arrive out of turn. Hold later text until earlier items have closed,
        // because splitting a long earlier final can consume more than one segment number.
        while let Some(id) = self.order.front() {
            let item = self.items.get_mut(id).expect("ordered item exists");
            let Some(final_text) = item.final_text.take() else {
                if item.partial != item.last_partial {
                    let event = StreamEvent::partial(self.next_segment, item.partial.clone());
                    if text::fits(&event) {
                        updates.push_back(StreamUpdate::Event(event));
                        item.last_partial.clone_from(&item.partial);
                    }
                }
                break;
            };
            let chunks = text::split_final(&final_text, self.next_segment)?;
            for chunk in chunks {
                let segment = Segment::new(self.next_segment, chunk, vec![]);
                updates.push_back(StreamUpdate::Event(StreamEvent::final_segment(
                    segment.clone(),
                )));
                if !segment.text.trim().is_empty() {
                    self.segments.push(segment);
                }
                self.next_segment += 1;
            }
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
