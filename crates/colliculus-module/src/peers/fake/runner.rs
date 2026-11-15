//! Scripted wire transport used through the production runner client.

use crate::peers::{runner::RunnerClient, PeerError, PeerTransport};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

/// Inspectable request parameters are test data, never Debug or log output.
#[derive(Clone, PartialEq)]
pub struct RunnerCall {
    pub method: String,
    pub params: Value,
}

impl fmt::Debug for RunnerCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunnerCall")
            .field("method", &self.method)
            .field("params", &"<redacted>")
            .finish()
    }
}

pub enum RunnerReply {
    Answer(Value),
    Refused(Value),
    Unavailable,
    Raw(Vec<u8>),
    /// Signals entry before blocking, so tests can deterministically close or
    /// relocate a call while a runner operation is in flight.
    Held {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        reply: Box<RunnerReply>,
    },
    Delayed(Duration, Box<RunnerReply>),
}

#[derive(Default)]
struct State {
    calls: Vec<RunnerCall>,
    replies: BTreeMap<String, VecDeque<RunnerReply>>,
}

#[derive(Clone, Default)]
pub struct RunnerFake(Arc<Mutex<State>>);

impl fmt::Debug for RunnerFake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RunnerFake(<redacted>)")
    }
}

impl RunnerFake {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn client(&self, vendor_timeout: Duration) -> RunnerClient {
        RunnerClient::new(Arc::new(self.clone()), vendor_timeout)
    }
    pub fn script(&self, method: &str, replies: Vec<RunnerReply>) {
        self.0
            .lock()
            .unwrap()
            .replies
            .insert(method.into(), replies.into());
    }
    pub fn calls(&self) -> Vec<RunnerCall> {
        self.0.lock().unwrap().calls.clone()
    }
}

#[async_trait]
impl PeerTransport for RunnerFake {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        let mut reply = {
            let mut state = self.0.lock().unwrap();
            state.calls.push(RunnerCall {
                method: method.into(),
                params,
            });
            state
                .replies
                .get_mut(method)
                .and_then(VecDeque::pop_front)
                .unwrap_or(RunnerReply::Unavailable)
        };
        loop {
            match reply {
                RunnerReply::Answer(value) => {
                    return cortexkit_role_llm_runner::wire::reply_body(&value)
                        .map_err(|_| PeerError::InvalidReply)
                }
                RunnerReply::Refused(value) => return Err(PeerError::Refused(value)),
                RunnerReply::Unavailable => return Err(PeerError::Unavailable),
                RunnerReply::Raw(bytes) => return Ok(bytes),
                RunnerReply::Held {
                    entered,
                    release,
                    reply: next,
                } => {
                    entered.notify_one();
                    release.notified().await;
                    reply = *next;
                }
                RunnerReply::Delayed(delay, next) => {
                    tokio::time::sleep(delay).await;
                    reply = *next;
                }
            }
        }
    }
}
