use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    describe::Engine,
    errors::Refusal,
    streams::{StreamAudioRequest, StreamEndRequest},
};
use serde::Deserialize;
use tokio::sync::oneshot;

use super::permanent;

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Input {
    Audio(StreamAudioRequest),
    End(StreamEndRequest),
}

impl Input {
    pub fn seq(&self) -> u64 {
        match self {
            Self::Audio(request) => request.seq,
            Self::End(request) => request.seq,
        }
    }
}

/// How much audio a stream may hold that it has already answered. A provider
/// that is slow to connect, or a missing frame, can keep audio waiting; past
/// this a frame keeps its reply, so the caller's own window of eight slows it
/// down instead of this module's memory growing.
const EARLY_BYTES_MAX: u64 = 4 * 1024 * 1024;
/// What a waiting frame counts for at least. A frame takes memory beside its audio,
/// so any number of empty or tiny ones would otherwise fit.
const FRAME_BYTES_MIN: u64 = 256;

type Reply = oneshot::Sender<Result<(), Refusal>>;

/// The most audio one stream may carry, in bytes, as its engine declares it.
#[derive(Default)]
pub(super) struct Limits {
    input_bytes: Option<u64>,
    /// The declared duration as bytes of the stream's 16-bit PCM.
    duration_bytes: Option<u64>,
}

impl Limits {
    pub fn new(engine: &Engine, format: &str) -> Self {
        let member = |prefix: &str| {
            format
                .split(';')
                .find_map(|member| member.strip_prefix(prefix)?.parse::<u64>().ok())
        };
        let rate = member("rate=").unwrap_or(24000);
        let channels = member("channels=").unwrap_or(1);
        Self {
            input_bytes: engine.max_input_bytes,
            duration_bytes: engine.max_duration_ms.map(|max| {
                let bytes = u128::from(max) * u128::from(rate) * u128::from(channels) * 2 / 1000;
                u64::try_from(bytes).unwrap_or(u64::MAX)
            }),
        }
    }

    /// The limit that `total` bytes of audio cross.
    fn crossed(&self, total: u64) -> Option<&'static str> {
        if self.input_bytes.is_some_and(|max| total > max) {
            Some("max_input_bytes")
        } else if self.duration_bytes.is_some_and(|max| total > max) {
            Some("max_duration_ms")
        } else {
            None
        }
    }
}

pub(super) struct Frame {
    /// None for the end of the audio, and for a frame that crossed a limit.
    pub data: Option<Vec<u8>>,
    /// The limit this frame crossed. It ends the stream when its turn comes.
    pub crossed: Option<&'static str>,
    /// None when the frame was answered before it was forwarded.
    pub reply: Option<Reply>,
}

impl Frame {
    /// The room it takes while it waits here.
    fn room(&self) -> u64 {
        let audio = self.data.as_ref().map_or(0, |data| data.len() as u64);
        audio.max(FRAME_BYTES_MIN)
    }
}

/// The window follows arrival, not forwarding: `arrival` is the next seq the
/// caller must send for the arrived frames to be contiguous. Only frames still
/// awaiting their answer count against the caller's eight unanswered requests.
///
/// The stream's limits count frames in the order they are accepted, which is not
/// always their order in the stream. A frame that arrives before an earlier one
/// takes its bytes at once, so its success answer stays true whatever arrives
/// later. The missing frame may then be the one that no longer fits: it crossed
/// the limit, so it is the one refused, although its seq is lower.
#[derive(Default)]
pub(super) struct Audio {
    limits: Limits,
    /// Bytes of every accepted frame, forwarded or not.
    accepted: u64,
    /// The room that answered frames take which still wait here.
    early: u64,
    forward: u64,
    arrival: u64,
    ahead: std::collections::BTreeSet<u64>,
    unanswered: usize,
    closed: bool,
    frames: BTreeMap<u64, Frame>,
}

impl Audio {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    pub fn has_frames(&self) -> bool {
        !self.frames.is_empty()
    }
    pub fn insert(
        &mut self,
        input: Input,
        setup_pending: bool,
    ) -> Result<oneshot::Receiver<Result<(), Refusal>>, Refusal> {
        let (reply, receive) = oneshot::channel();
        self.insert_reply(input, setup_pending, reply)?;
        Ok(receive)
    }

    pub fn insert_reply(
        &mut self,
        input: Input,
        setup_pending: bool,
        reply: Reply,
    ) -> Result<(), Refusal> {
        match self.arrive(input) {
            Ok((seq, data)) => {
                let crossed = self.count(seq, data.as_deref());
                let frame = Frame {
                    data: data.filter(|_| crossed.is_none()),
                    crossed,
                    reply: Some(reply),
                };
                self.frames.insert(seq, frame);
                self.unanswered += 1;
                self.answer_early(seq, setup_pending);
                Ok(())
            }
            Err(error) => {
                let _ = reply.send(Err(error.clone()));
                Err(error)
            }
        }
    }

    fn arrive(&mut self, input: Input) -> Result<(u64, Option<Vec<u8>>), Refusal> {
        if self.closed {
            return Err(permanent("stream_closed"));
        }
        let (seq, data) = match input {
            Input::Audio(request) => {
                // Bound before decoding too, so a malformed request cannot allocate without limit.
                if request.data.len() as u64 > cortexkit_role_media::CHUNK_MAX.div_ceil(3) * 4 {
                    return Err(invalid("data"));
                }
                let data = STANDARD.decode(request.data).map_err(|_| invalid("data"))?;
                if data.len() as u64 > cortexkit_role_media::CHUNK_MAX {
                    return Err(invalid("data"));
                }
                (request.seq, Some(data))
            }
            Input::End(request) => {
                if !request.end {
                    return Err(invalid("end"));
                }
                (request.seq, None)
            }
        };
        if self.unanswered >= 8
            || seq < self.arrival
            || seq - self.arrival >= 8
            || self.ahead.contains(&seq)
        {
            return Err(permanent("stream_seq_mismatch"));
        }
        if seq == self.arrival {
            self.arrival += 1;
            while self.ahead.remove(&self.arrival) {
                self.arrival += 1;
            }
        } else {
            self.ahead.insert(seq);
        }
        Ok((seq, data))
    }

    /// Counts a new frame toward the stream's limits, and names the limit it
    /// crosses. A frame after one that crossed is never forwarded, so it takes
    /// no room from the frames before that one.
    fn count(&mut self, seq: u64, data: Option<&[u8]>) -> Option<&'static str> {
        if self.behind_crossed(seq) {
            return None;
        }
        let total = self
            .accepted
            .saturating_add(data.map_or(0, |data| data.len() as u64));
        let crossed = self.limits.crossed(total);
        if crossed.is_none() {
            self.accepted = total;
        }
        crossed
    }

    fn behind_crossed(&self, seq: u64) -> bool {
        self.frames
            .range(..seq)
            .any(|(_, frame)| frame.crossed.is_some())
    }

    /// Answers a frame that waits here, if it may be answered before it is
    /// forwarded: while the provider isn't ready, or while an earlier frame is
    /// missing, and only up to [`EARLY_BYTES_MAX`]. Every other frame keeps its
    /// reply until forwarding, which bounds writes behind a stalled provider.
    fn answer_early(&mut self, seq: u64, setup_pending: bool) {
        if !setup_pending && !self.ahead.contains(&seq) || self.behind_crossed(seq) {
            return;
        }
        let Some(frame) = self.frames.get_mut(&seq) else {
            return;
        };
        let early = self.early + frame.room();
        if frame.crossed.is_some() || early > EARLY_BYTES_MAX {
            return;
        }
        if let Some(reply) = frame.reply.take() {
            let _ = reply.send(Ok(()));
            self.early = early;
            self.unanswered -= 1;
        }
    }

    pub fn pop(&mut self) -> Option<Frame> {
        let frame = self.frames.remove(&self.forward)?;
        self.forward += 1;
        if frame.reply.is_none() {
            self.early -= frame.room();
            // The frames beyond a missing one may have waited for this room. The
            // others are answered when it is their turn to be forwarded.
            for seq in self.ahead.clone() {
                self.answer_early(seq, false);
            }
        }
        Some(frame)
    }

    /// Called once a popped frame that still held its reply has been answered.
    pub fn answered(&mut self) {
        self.unanswered -= 1;
    }

    pub fn close(&mut self) {
        self.closed = true;
        for (_, frame) in std::mem::take(&mut self.frames) {
            if let Some(reply) = frame.reply {
                let _ = reply.send(Err(frame
                    .crossed
                    .map_or_else(|| permanent("stream_closed"), too_large)));
            }
        }
    }
}

/// The refusal of a frame that crossed one of the stream's limits.
pub(super) fn too_large(limit: &str) -> Refusal {
    let mut refusal = permanent("input_too_large");
    let members = &mut refusal.detail.members;
    members.insert("field".into(), "audio".into());
    members.insert("limit".into(), limit.into());
    refusal
}

pub(super) fn invalid(field: &str) -> Refusal {
    let mut refusal = permanent("invalid_params");
    refusal.detail.members.insert("field".into(), field.into());
    refusal
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(seq: u64) -> Input {
        Input::Audio(StreamAudioRequest::new(
            "invented-stream".into(),
            seq,
            STANDARD.encode([seq as u8]),
        ))
    }

    #[test]
    fn setup_buffering_answers_past_eight_and_the_window_follows_arrival() {
        let mut audio = Audio::default();
        // A caller paced in real time keeps sending while the vendor connects.
        for seq in 0..20 {
            let mut reply = audio.insert(frame(seq), true).unwrap();
            assert!(matches!(reply.try_recv(), Ok(Ok(()))), "seq {seq}");
        }
        assert_eq!(audio.unanswered, 0);
        assert_eq!(
            audio.insert(frame(28), true).unwrap_err().code,
            "stream_seq_mismatch"
        );
        assert_eq!(
            audio.insert(frame(19), true).unwrap_err().code,
            "stream_seq_mismatch"
        );
        for seq in 0..20 {
            assert_eq!(audio.pop().unwrap().data, Some(vec![seq as u8]));
        }
    }

    #[test]
    fn reordered_buffering_advances_only_after_the_gap_is_filled() {
        let mut audio = Audio::default();
        for seq in (1..8).rev() {
            let mut reply = audio.insert(frame(seq), false).unwrap();
            assert!(matches!(reply.try_recv(), Ok(Ok(()))), "seq {seq}");
        }
        assert_eq!(audio.unanswered, 0);
        assert_eq!(
            audio.insert(frame(8), false).unwrap_err().code,
            "stream_seq_mismatch"
        );
        assert!(audio.pop().is_none());
        let _first = audio.insert(frame(0), false).unwrap();
        assert_eq!(
            audio.insert(frame(7), false).unwrap_err().code,
            "stream_seq_mismatch"
        );
        for seq in 0..8 {
            assert_eq!(audio.pop().unwrap().data, Some(vec![seq as u8]));
        }
    }

    #[test]
    fn contiguous_frames_behind_a_stalled_write_count_against_eight() {
        let mut audio = Audio::default();
        let mut replies: Vec<_> = (0..8)
            .map(|seq| audio.insert(frame(seq), false).unwrap())
            .collect();
        assert!(replies.iter_mut().all(|reply| reply.try_recv().is_err()));
        assert_eq!(
            audio.insert(frame(8), false).unwrap_err().code,
            "stream_seq_mismatch"
        );
        let written = audio.pop().unwrap();
        let _ = written.reply.unwrap().send(Ok(()));
        audio.answered();
        assert!(audio.insert(frame(8), false).is_ok());
    }

    fn sized(seq: u64, bytes: usize) -> Input {
        Input::Audio(StreamAudioRequest::new(
            "invented-stream".into(),
            seq,
            STANDARD.encode(vec![seq as u8; bytes]),
        ))
    }

    fn limited(bytes: u64) -> Audio {
        Audio::new(Limits {
            input_bytes: Some(bytes),
            duration_bytes: None,
        })
    }

    type Receive = oneshot::Receiver<Result<(), Refusal>>;

    fn accepted(reply: &mut Receive) -> bool {
        matches!(reply.try_recv(), Ok(Ok(())))
    }

    fn waiting(reply: &mut Receive) -> bool {
        matches!(reply.try_recv(), Err(oneshot::error::TryRecvError::Empty))
    }

    #[test]
    fn audio_past_four_mebibytes_keeps_its_reply_until_the_provider_takes_some() {
        const MIB: usize = 1024 * 1024;
        let mut audio = Audio::default();
        let mut replies: Vec<_> = (0..6)
            .map(|seq| audio.insert(sized(seq, MIB), true).unwrap())
            .collect();
        assert!(replies[..4].iter_mut().all(accepted));
        assert!(replies[4..].iter_mut().all(waiting));
        // Its place in the stream is taken: the window goes on from it.
        assert_eq!(
            audio.insert(sized(5, MIB), true).unwrap_err().code,
            "stream_seq_mismatch"
        );
        for seq in 0..6 {
            let frame = audio.pop().unwrap();
            assert_eq!(frame.data.unwrap(), vec![seq as u8; MIB]);
            assert_eq!(frame.reply.is_some(), seq >= 4);
        }
    }

    #[test]
    fn empty_frames_take_room_too() {
        let mut audio = Audio::default();
        let answered = EARLY_BYTES_MAX / FRAME_BYTES_MIN;
        for seq in 0..answered {
            let mut reply = audio.insert(sized(seq, 0), true).unwrap();
            assert!(accepted(&mut reply), "seq {seq}");
        }
        let mut late = audio.insert(sized(answered, 0), true).unwrap();
        assert!(waiting(&mut late));
        for seq in 0..=answered {
            let frame = audio.pop().unwrap();
            assert_eq!(frame.data, Some(vec![]));
            assert_eq!(frame.reply.is_some(), seq == answered);
        }
        assert_eq!(audio.early, 0);
    }

    #[test]
    fn frames_beyond_a_gap_share_the_room_and_are_answered_when_there_is_some() {
        const FULL: usize = cortexkit_role_media::CHUNK_MAX as usize;
        let mut audio = Audio::default();
        let _first = audio.insert(sized(0, FULL), true).unwrap();
        let _second = audio.insert(sized(1, FULL), true).unwrap();
        // Seq 2 is missing, and the two before it fill the room.
        let mut ahead = audio.insert(sized(3, FULL), true).unwrap();
        assert!(waiting(&mut ahead));
        assert!(audio.pop().is_some());
        assert!(accepted(&mut ahead));
        assert_eq!(audio.unanswered, 0);
    }

    #[test]
    fn an_early_frame_keeps_its_success_and_the_missing_one_is_refused() {
        let mut audio = limited(3);
        let mut early = audio.insert(sized(1, 2), false).unwrap();
        assert!(accepted(&mut early));
        // A repeated seq is refused and takes no more room.
        assert_eq!(
            audio.insert(sized(1, 2), false).unwrap_err().code,
            "stream_seq_mismatch"
        );
        let mut missing = audio.insert(sized(0, 2), false).unwrap();
        assert!(waiting(&mut missing));
        let frame = audio.pop().unwrap();
        assert_eq!((frame.data, frame.crossed), (None, Some("max_input_bytes")));
        let refusal = too_large(frame.crossed.unwrap());
        assert_eq!(refusal.code, "input_too_large");
        assert_eq!(refusal.detail.members["field"], "audio");
        assert_eq!(refusal.detail.members["limit"], "max_input_bytes");
    }

    #[test]
    fn a_missing_frame_that_fits_beside_an_early_one_reaches_the_limit_exactly() {
        let mut audio = limited(4);
        assert!(accepted(&mut audio.insert(sized(1, 2), false).unwrap()));
        let _missing = audio.insert(sized(0, 2), false).unwrap();
        // Forwarding counts nothing a second time, so the end still fits.
        for seq in 0..2 {
            assert_eq!(audio.pop().unwrap().data, Some(vec![seq as u8; 2]));
        }
        let over = audio.insert(sized(2, 1), false).unwrap();
        assert_eq!(audio.pop().unwrap().crossed, Some("max_input_bytes"));
        drop(over);
    }

    #[test]
    fn frames_before_one_that_crossed_are_still_forwarded_and_those_after_it_never() {
        for setup_pending in [false, true] {
            let mut audio = limited(4);
            let mut over = audio.insert(sized(2, 5), setup_pending).unwrap();
            let mut after = audio.insert(sized(3, 1), setup_pending).unwrap();
            assert!(waiting(&mut over) && waiting(&mut after));
            for seq in 0..2 {
                let _ = audio.insert(sized(seq, 2), setup_pending).unwrap();
                assert_eq!(audio.pop().unwrap().data, Some(vec![seq as u8; 2]));
            }
            assert_eq!(audio.pop().unwrap().crossed, Some("max_input_bytes"));
            audio.close();
            assert_eq!(after.try_recv().unwrap().unwrap_err().code, "stream_closed");
        }
    }

    #[test]
    fn the_declared_duration_is_counted_at_the_format_s_rate() {
        let engine: Engine = serde_json::from_value(serde_json::json!({
            "kind":"stream_transcribe", "provider":"invented", "model":"invented-model",
            "local":false, "formats":["audio/L16"], "latency_class":"realtime",
            "max_input_bytes":1000, "max_duration_ms":2
        }))
        .unwrap();
        let limits = Limits::new(&engine, "audio/L16;rate=16000;channels=1");
        assert_eq!(limits.crossed(64), None);
        assert_eq!(limits.crossed(65), Some("max_duration_ms"));
        assert_eq!(limits.crossed(1001), Some("max_input_bytes"));
        assert_eq!(
            Limits::new(&engine, "audio/L16").duration_bytes,
            Some(96),
            "a format that names no rate is 24 kHz mono"
        );
    }
}
