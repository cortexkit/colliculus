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
        let (reply, receive) = oneshot::channel();
        if setup_pending || !in_order {
            // Held while setup is pending or ahead of a gap, the frame is already
            // the provider's, so it is answered now. A gap bounds the second case
            // to the window; setup's deadline bounds the first. A contiguous frame
            // behind an unfinished write keeps its reply until its own write, so
            // the eight-request limit bounds what waits behind a stalled vendor.
            let _ = reply.send(Ok(()));
            self.frames.insert(seq, Frame { data, reply: None });
            return Ok(receive);
        }
        self.frames.insert(
            seq,
            Frame {
                data,
                reply: Some(reply),
            },
        );
        self.unanswered += 1;
        Ok(receive)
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
