use std::collections::{BTreeSet, VecDeque};

use serde_json::Value;

use crate::engine::realtime::{
    CallReport, CallUpdate, FunctionCall, InputTokenDetails, TokenDetails, TokenUsage, VendorError,
};
use cortexkit_role_media::realtime::RealtimePurpose;

use super::{common, failure, EngineFailure, Outcome};
use crate::openai::stream::usage;

#[derive(Default)]
pub(super) struct State {
    voice_front: bool,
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
    pub fn new(purpose: RealtimePurpose) -> Self {
        Self {
            voice_front: purpose == RealtimePurpose::VoiceFront,
            ..Self::default()
        }
    }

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
                    if self.voice_front {
                        updates.push_back(CallUpdate::InputTranscript {
                            item_id: item.into(),
                            text: frame["transcript"]
                                .as_str()
                                .ok_or_else(|| failure(Outcome::MalformedReply, None))?
                                .into(),
                        });
                    }
                    // Deliver usage before closure so a consumer that stops reading
                    // at ItemClosed cannot miss the final increment.
                    if !measurements.is_empty() {
                        updates.push_back(if self.voice_front {
                            CallUpdate::TranscriptionUsage(measurements)
                        } else {
                            CallUpdate::Usage(measurements)
                        });
                    }
                    self.close(item, updates);
                }
            }
            "conversation.item.input_audio_transcription.failed" => {
                let code = common::provider_code(frame.pointer("/error/code"));
                if let Some(outcome) = super::super::realtime_error_outcome(code.as_deref()) {
                    return Err(failure(outcome, code));
                }
                let item = id(&frame, "item_id")?;
                let index = content_index(&frame)?;
                let first = self.completed.insert((item.into(), index));
                if self.voice_front && first {
                    updates.push_back(CallUpdate::InputTranscriptionFailed {
                        item_id: item.into(),
                    });
                }
                // A failed item has no vendor measurement, even if an unexpected
                // payload member resembles usage. Missing is not zero.
                self.close(item, updates);
            }
            "response.done" => {
                let response = &frame["response"];
                let response_id = id(response, "id")?;
                if self.responses.insert(response_id.into()) {
                    if self.voice_front {
                        if let Some(items) = response["output"].as_array() {
                            for item in items {
                                if item["type"].as_str() == Some("function_call") {
                                    updates.push_back(CallUpdate::FunctionCall(function_call(
                                        item,
                                        response_id,
                                    )?));
                                }
                            }
                        }
                        let usage = raw_usage(&response["usage"]);
                        if usage
                            .as_ref()
                            .is_some_and(|usage| usage.totals_without_details)
                        {
                            tracing::warn!(count = 1_u64, "realtime totals-only usage report");
                        }
                        updates.push_back(CallUpdate::ResponseDone {
                            response_id: response_id.into(),
                            usage: usage.map(Box::new),
                        });
                        return Ok(());
                    }
                    let measurements = usage::response(&response["usage"], response_id);
                    usage::accumulate(&mut self.measurements, &measurements)?;
                    if !measurements.is_empty() {
                        updates.push_back(CallUpdate::Usage(measurements));
                    }
                }
            }
            "response.function_call_arguments.done" if self.voice_front => {
                updates.push_back(CallUpdate::FunctionCall(function_call(
                    &frame,
                    id(&frame, "response_id")?,
                )?));
            }
            "response.created" if self.voice_front => {
                let response_id = id(&frame["response"], "id")?.into();
                updates.push_back(
                    if frame
                        .pointer("/response/metadata/colliculus")
                        .and_then(Value::as_str)
                        == Some("final_speech")
                    {
                        CallUpdate::FinalSpeechCreated { response_id }
                    } else {
                        CallUpdate::ResponseCreated { response_id }
                    },
                );
            }
            "response.output_audio_transcript.done" if self.voice_front => {
                updates.push_back(CallUpdate::FrontTranscript {
                    item_id: id(&frame, "item_id")?.into(),
                    text: frame["transcript"]
                        .as_str()
                        .ok_or_else(|| failure(Outcome::MalformedReply, None))?
                        .into(),
                });
            }
            "output_audio_buffer.started" if self.voice_front => {
                updates.push_back(CallUpdate::FrontSpeechStarted {
                    response_id: id(&frame, "response_id")?.into(),
                });
            }
            "output_audio_buffer.stopped" | "output_audio_buffer.cleared" if self.voice_front => {
                updates.push_back(CallUpdate::FrontSpeechStopped {
                    response_id: id(&frame, "response_id")?.into(),
                });
            }
            "session.updated" if self.voice_front => {
                updates.push_back(CallUpdate::SessionUpdated {
                    instructions: frame
                        .pointer("/session/instructions")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                })
            }
            "error" => {
                let code = common::provider_code(frame.pointer("/error/code"));
                if let Some(outcome) = super::super::realtime_error_outcome(code.as_deref()) {
                    return Err(failure(outcome, code));
                }
                if !self.voice_front {
                    return Err(failure(Outcome::Refused, code));
                }
                let error = VendorError {
                    event_id: common::provider_code(frame.pointer("/error/event_id")),
                    error_type: common::provider_code(frame.pointer("/error/type")),
                    code,
                };
                tracing::warn!(
                    error_type = error.error_type,
                    code = error.code,
                    event_id = error.event_id,
                    "realtime vendor error"
                );
                updates.push_back(CallUpdate::VendorError(error));
            }
            _ => {}
        }
        Ok(())
    }
}

fn function_call(frame: &Value, response_id: &str) -> Result<FunctionCall, EngineFailure> {
    Ok(FunctionCall {
        response_id: response_id.into(),
        call_id: id(frame, "call_id")?.into(),
        name: frame["name"]
            .as_str()
            .ok_or_else(|| failure(Outcome::MalformedReply, None))?
            .into(),
        arguments: frame["arguments"]
            .as_str()
            .ok_or_else(|| failure(Outcome::MalformedReply, None))?
            .into(),
    })
}

fn count(value: &Value) -> Option<String> {
    value
        .get("numeric_lexeme")?
        .as_str()
        .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .map(str::to_owned)
}

fn details(value: &Value) -> Option<TokenDetails> {
    value.is_object().then(|| TokenDetails {
        text_tokens: count(&value["text_tokens"]),
        audio_tokens: count(&value["audio_tokens"]),
        image_tokens: count(&value["image_tokens"]),
    })
}

fn raw_usage(value: &Value) -> Option<TokenUsage> {
    if !value.is_object() {
        return None;
    }
    let input = &value["input_token_details"];
    let mut usage = TokenUsage {
        total_tokens: count(&value["total_tokens"]),
        input_tokens: count(&value["input_tokens"]),
        output_tokens: count(&value["output_tokens"]),
        input_token_details: details(input).map(|tokens| InputTokenDetails {
            tokens,
            cached_tokens: count(&input["cached_tokens"]),
            cached_tokens_details: details(&input["cached_tokens_details"]),
        }),
        output_token_details: details(&value["output_token_details"]),
        totals_without_details: false,
    };
    usage.totals_without_details = (usage.total_tokens.is_some()
        || usage.input_tokens.is_some()
        || usage.output_tokens.is_some())
        && (usage.input_token_details.is_none() || usage.output_token_details.is_none());
    Some(usage)
}
