//! Streaming vendor boundary; the caller owns validation, admission and persistence.

use async_trait::async_trait;
use cortexkit_role_media::{streams::Segment, streams::StreamEvent, usage::Measurement};

use super::{EngineCredential, EngineFailure};

/// The catalog base is captured for this stream, not looked up again while it runs.
pub struct StreamEngineRequest {
    pub base_url: String,
    pub credential: EngineCredential,
}

#[derive(Debug, Clone)]
pub struct StreamEngineReport {
    pub segments: Vec<Segment>,
    /// Empty means the vendor reported nothing, not that the stream used zero audio.
    pub measurements: Vec<Measurement>,
    pub failure: Option<EngineFailure>,
}

#[derive(Debug, Clone)]
pub enum StreamUpdate {
    Event(StreamEvent),
    /// Incremental vendor measurements, independent of the cumulative terminal totals.
    /// Persist each increment once; the terminal report already includes it.
    Usage(Vec<Measurement>),
    Finished(StreamEngineReport),
}

#[async_trait]
pub trait StreamEngine: Send + Sync {
    async fn open(
        &self,
        request: StreamEngineRequest,
    ) -> Result<Box<dyn StreamSession>, EngineFailure>;
}

#[async_trait]
pub trait StreamSession: Send {
    /// Returns only after the append has been written to the vendor socket.
    async fn append_audio(&mut self, audio: &[u8]) -> Result<(), EngineFailure>;
    /// Stops input and starts a bounded wait for results from previously submitted audio.
    async fn end_input(&mut self) -> Result<(), EngineFailure>;
    /// May be cancelled while waiting for the next stream update. Returns Finished once, then None.
    async fn next_update(&mut self) -> Option<StreamUpdate>;
    /// Also available when the caller must end the stream for an external reason.
    fn report(&self) -> StreamEngineReport;
}

/// Enforce the provider's encoded event budget independently of the vendor adapter.
/// The caller keeps one counter per stream; dropped partials never consume a number.
pub fn normalize_event(
    event: StreamEvent,
    next_segment: &mut u64,
) -> Result<Vec<StreamEvent>, EngineFailure> {
    use cortexkit_role_media::MESSAGE_MAX;
    let fits = |event: &StreamEvent| {
        serde_json::to_vec(event).is_ok_and(|bytes| bytes.len() <= MESSAGE_MAX)
    };
    let malformed = || EngineFailure::Classified {
        outcome: super::ClassifiedOutcome::MalformedReply,
        provider_code: None,
        retry_after_ms: None,
        message: "transcription cannot fit a word within the message budget".into(),
    };
    match event {
        StreamEvent::Partial { text, .. } => {
            let event = StreamEvent::partial(*next_segment, text);
            Ok(if fits(&event) { vec![event] } else { vec![] })
        }
        StreamEvent::Final { text, words, .. } => {
            let mut emitted = Vec::new();
            let mut offset = 0;
            let mut word_offset = 0;
            loop {
                let whole = StreamEvent::Final {
                    segment: *next_segment,
                    text: text[offset..].into(),
                    words: words[word_offset..].to_vec(),
                };
                if fits(&whole) {
                    emitted.push(whole);
                    *next_segment += 1;
                    return Ok(emitted);
                }
                // Search whitespace boundaries in the original text, retaining every byte
                // and assigning each word/timing to exactly one resulting event.
                let mut word_ends = Vec::new();
                let mut word_starts = Vec::new();
                let mut cursor = offset;
                for word in &words[word_offset..] {
                    let relative = text[cursor..].find(&word.text).ok_or_else(malformed)?;
                    word_starts.push(cursor + relative);
                    cursor += relative + word.text.len();
                    word_ends.push(cursor);
                }
                let mut boundaries = Vec::new();
                let mut word_count = 0;
                for (relative, ch) in text[offset..].char_indices() {
                    if ch.is_whitespace() && (words.is_empty() || ch == ' ') {
                        let end = offset + relative + ch.len_utf8();
                        while word_count < word_ends.len() && word_ends[word_count] <= end {
                            word_count += 1;
                        }
                        if words.is_empty()
                            || word_count > 0
                                && (word_count == word_starts.len()
                                    || end <= word_starts[word_count])
                        {
                            boundaries.push((end, word_offset + word_count));
                        }
                    }
                }
                let mut low = 0;
                let mut high = boundaries.len();
                while low < high {
                    let mid = (low + high) / 2;
                    let (end, words_end) = boundaries[mid];
                    let candidate = StreamEvent::Final {
                        segment: *next_segment,
                        text: text[offset..end].into(),
                        words: words[word_offset..words_end].to_vec(),
                    };
                    if fits(&candidate) {
                        low = mid + 1;
                    } else {
                        high = mid;
                    }
                }
                if low == 0 {
                    return Err(malformed());
                }
                let (end, words_end) = boundaries[low - 1];
                // Timed chunks rejoin with one ASCII space. Transfer only that
                // separator; trimming would discard tabs, newlines or extra spaces.
                let chunk = if words.is_empty() {
                    &text[offset..end]
                } else {
                    text[offset..end]
                        .strip_suffix(' ')
                        .expect("timed-word boundary is an ASCII space")
                };
                emitted.push(StreamEvent::Final {
                    segment: *next_segment,
                    text: chunk.into(),
                    words: words[word_offset..words_end].to_vec(),
                });
                offset = end;
                word_offset = words_end;
                *next_segment += 1;
            }
        }
        _ => Err(malformed()),
    }
}
