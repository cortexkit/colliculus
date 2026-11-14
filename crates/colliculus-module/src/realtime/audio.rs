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
    pub reply: oneshot::Sender<Result<(), Refusal>>,
}

#[derive(Default)]
pub(super) struct Audio {
    next: u64,
    in_flight: usize,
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
        if self.in_flight >= 8
            || seq < self.next
            || seq - self.next >= 8
            || self.frames.contains_key(&seq)
        {
            return Err(permanent("stream_seq_mismatch"));
        }
        let (reply, receive) = oneshot::channel();
        self.frames.insert(seq, Frame { data, reply });
        self.in_flight += 1;
        if setup_pending || seq != self.next {
            // A held frame is already owned by the provider, even while setup or
            // an earlier sequence is pending. The window still bounds its memory.
            let (held, receive) = oneshot::channel();
            let _ = held.send(Ok(()));
            return Ok(receive);
        }
        Ok(receive)
    }

    pub fn pop(&mut self) -> Option<Frame> {
        let frame = self.frames.remove(&self.next)?;
        // A popped frame still occupies the reply window until the socket write completes.
        self.next += 1;
        Some(frame)
    }

    pub fn answered(&mut self) {
        self.in_flight -= 1;
    }

    pub fn close(&mut self) {
        self.closed = true;
        for (_, frame) in std::mem::take(&mut self.frames) {
            let _ = frame.reply.send(Err(permanent("stream_closed")));
        }
    }
}

pub(super) fn invalid(field: &str) -> Refusal {
    let mut refusal = permanent("invalid_params");
    refusal.detail.members.insert("field".into(), field.into());
    refusal
}
