use std::collections::{BTreeSet, VecDeque};

use serde_json::Value;

use crate::engine::realtime::{CallReport, CallUpdate};

use super::{common, failure, EngineFailure, Outcome};
use crate::openai::stream::usage;

#[derive(Default)]
pub(super) struct State {
    pending: BTreeSet<String>,
    closed: BTreeSet<String>,
    completed: BTreeSet<(String, u64)>,
    responses: BTreeSet<String>,
    measurements: Vec<cortexkit_role_media::usage::Measurement>,
    pub failure: Option<EngineFailure>,
}

fn id<'a>(frame: &'a Value, field: &str) -> Result<&'a str, EngineFailure> {
    frame[field]
        .as_str()
        .filter(|value| !value.is_empty() && value.chars().count() <= 256)
        .ok_or_else(|| failure(Outcome::MalformedReply, None))
}

fn content_index(frame: &Value) -> Result<u64, EngineFailure> {
    frame["content_index"]["numeric_lexeme"]
        .as_str()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| failure(Outcome::MalformedReply, None))
}

impl State {
    pub fn report(&self) -> CallReport {
        CallReport {
            measurements: self.measurements.clone(),
            pending_item_ids: self.pending.iter().cloned().collect(),
            failure: self.failure.clone(),
        }
    }

    fn close(&mut self, item: &str, updates: &mut VecDeque<CallUpdate>) {
        self.pending.remove(item);
        if self.closed.insert(item.into()) {
            updates.push_back(CallUpdate::ItemClosed(item.into()));
        }
    }

    pub fn ingest(
        &mut self,
        frame: Value,
        updates: &mut VecDeque<CallUpdate>,
    ) -> Result<(), EngineFailure> {
        match frame["type"]
            .as_str()
            .ok_or_else(|| failure(Outcome::MalformedReply, None))?
        {
            "input_audio_buffer.speech_started" => updates.push_back(CallUpdate::SpeechStarted),
            "input_audio_buffer.speech_stopped" => updates.push_back(CallUpdate::SpeechStopped),
            "input_audio_buffer.committed" => {
                let item = id(&frame, "item_id")?;
                if !self.closed.contains(item) && self.pending.insert(item.into()) {
                    updates.push_back(CallUpdate::ItemOpened(item.into()));
                }
            }
            "conversation.item.input_audio_transcription.delta" => {
                let item = id(&frame, "item_id")?;
                let index = content_index(&frame)?;
                if !self.completed.contains(&(item.into(), index)) {
                    updates.push_back(CallUpdate::TranscriptionActivity);
                }
            }
            "conversation.item.input_audio_transcription.completed" => {
                let item = id(&frame, "item_id")?;
                let index = content_index(&frame)?;
                if self.completed.insert((item.into(), index)) {
                    let measurements = usage::transcription(&frame["usage"], item);
                    usage::accumulate(&mut self.measurements, &measurements)?;
                    updates.push_back(CallUpdate::TranscriptionActivity);
                    // Deliver usage before closure so a consumer that stops reading
                    // at ItemClosed cannot miss the final increment.
                    if !measurements.is_empty() {
                        updates.push_back(CallUpdate::Usage(measurements));
                    }
                    self.close(item, updates);
                }
            }
            "conversation.item.input_audio_transcription.failed" => {
                let item = id(&frame, "item_id")?;
                let index = content_index(&frame)?;
                self.completed.insert((item.into(), index));
                // A failed item has no vendor measurement, even if an unexpected
                // payload member resembles usage. Missing is not zero.
                self.close(item, updates);
            }
            "response.done" => {
                let response = &frame["response"];
                let response_id = id(response, "id")?;
                if self.responses.insert(response_id.into()) {
                    let measurements = usage::response(&response["usage"], response_id);
                    usage::accumulate(&mut self.measurements, &measurements)?;
                    if !measurements.is_empty() {
                        updates.push_back(CallUpdate::Usage(measurements));
                    }
                }
            }
            "error" => {
                return Err(failure(
                    Outcome::Refused,
                    common::provider_code(frame.pointer("/error/code")),
                ));
            }
            _ => {}
        }
        Ok(())
    }
}
