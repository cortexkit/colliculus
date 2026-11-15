use std::collections::BTreeMap;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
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

pub(super) struct Frame {
    pub data: Option<Vec<u8>>,
    /// None when the frame was answered on arrival because it was buffered.
    pub reply: Option<oneshot::Sender<Result<(), Refusal>>>,
}

/// The window follows arrival, not forwarding: `arrival` is the next seq the
/// caller must send for the arrived frames to be contiguous. Only frames still
/// awaiting their answer count against the caller's eight unanswered requests.
#[derive(Default)]
pub(super) struct Audio {
    forward: u64,
    arrival: u64,
    ahead: std::collections::BTreeSet<u64>,
    unanswered: usize,
    closed: bool,
    frames: BTreeMap<u64, Frame>,
}

impl Audio {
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
        reply: oneshot::Sender<Result<(), Refusal>>,
    ) -> Result<(), Refusal> {
        let result = self.insert_frame(input, setup_pending);
        match result {
            Ok((seq, data, answer_now)) => {
                let reply = if answer_now {
                    let _ = reply.send(Ok(()));
                    None
                } else {
                    self.unanswered += 1;
                    Some(reply)
                };
                self.frames.insert(seq, Frame { data, reply });
                Ok(())
            }
            Err(error) => {
                let _ = reply.send(Err(error.clone()));
                Err(error)
            }
        }
    }

    fn insert_frame(
        &mut self,
        input: Input,
        setup_pending: bool,
    ) -> Result<(u64, Option<Vec<u8>>, bool), Refusal> {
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
        let in_order = seq == self.arrival;
        if in_order {
            self.arrival += 1;
            while self.ahead.remove(&self.arrival) {
                self.arrival += 1;
            }
        } else {
            self.ahead.insert(seq);
        }
        // Setup-buffered frames and frames ahead of a gap are held already.
        // Once ready, contiguous frames keep their replies until forwarding,
        // bounding writes behind a stalled vendor.
        Ok((seq, data, setup_pending || !in_order))
    }

    pub fn pop(&mut self) -> Option<Frame> {
        let frame = self.frames.remove(&self.forward)?;
        self.forward += 1;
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
                let _ = reply.send(Err(permanent("stream_closed")));
            }
        }
    }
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
}
