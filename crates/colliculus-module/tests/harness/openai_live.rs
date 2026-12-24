//! GPT-Live fixture vendor: sessions are created on, and closed at, the
//! kit's `RecordingVendor`. The server connection answers `session.close`
//! with `session.closed` carrying the seconds the kit scripted for the session,
//! or else the seconds it ran, in the shape of OpenAI's Live docs
//! (live-conv.md, "Usage and graceful close"). A request for help the kit
//! queued arrives as a `session.delegation.created` event.

use super::*;
use colliculus_engines::{
    engine::{ClassifiedOutcome, EngineFailure},
    openai_live::*,
};
use cortexkit_role_media::describe::Kind;
use std::collections::VecDeque;
use tokio::sync::mpsc;

pub fn is_live(engine: &Engine) -> bool {
    engine.kind == Kind::Realtime && engine.model == MODEL
}

/// The server connections the fixture vendor opened, by session id. A test
/// delivers vendor events through them (the person's transcript, requests
/// for help) to the call that joined the session, as OpenAI's server
/// connection would, and may set the standby time a session's close reports.
#[derive(Default)]
pub struct Connections {
    events: Mutex<BTreeMap<String, mpsc::UnboundedSender<LiveEvent>>>,
    /// Standby milliseconds `session.closed` reports; zero when unset.
    paused_ms: Mutex<BTreeMap<String, u64>>,
    /// When each session was created, on the harness clock. A session belongs to
    /// the vendor, so a restarted module can still join it.
    created: Mutex<BTreeMap<String, u64>>,
}

impl Connections {
    /// Delivers `event` on the session's newest connection. False when no
    /// call has joined the session or its connection has gone.
    pub fn send(&self, session_id: &str, event: LiveEvent) -> bool {
        self.events
            .lock()
            .unwrap()
            .get(session_id)
            .is_some_and(|events| events.send(event).is_ok())
    }

    /// Makes the session's `session.closed` report `paused_ms` of standby
    /// beside the seconds it ran, as OpenAI reports time the voice spent
    /// paused. The fixture otherwise reports none.
    pub fn set_paused_ms(&self, session_id: &str, paused_ms: u64) {
        self.paused_ms
            .lock()
            .unwrap()
            .insert(session_id.into(), paused_ms);
    }
}

fn seconds(ms: u64) -> String {
    format!("{}.{:03}", ms / 1_000, ms % 1_000)
}

/// The usage the kit scripted for a session, as `session.closed` would carry it.
/// OpenAI reports a GPT-Live call only in seconds of its one model, so token
/// counts and other models' usage in the script have no place here.
fn scripted_usage(vendor: &RecordingVendor, session_id: &str) -> Option<LiveUsage> {
    let script = vendor.live_usage(session_id)?;
    let measurements = match script.get("models").and_then(Value::as_array) {
        Some(models) => models
            .iter()
            .find(|model| model["model"] == MODEL)
            .map(|model| model["measurements"].clone())
            .unwrap_or_default(),
        None => script,
    };
    let active_seconds = measurements
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["role"] == "input_audio" && entry["unit"] == "second")
        .and_then(|entry| entry["quantity"].as_str())
        .map(str::to_owned);
    Some(LiveUsage {
        seconds: active_seconds.clone(),
        active_seconds,
        paused_seconds: None,
    })
}

/// What OpenAI sends when the person asks for something the voice can't answer.
fn help_events(n: u64) -> [LiveEvent; 2] {
    let (start_ms, end_ms) = (n * 1_000, n * 1_000 + 500);
    [
        json!({"type":"session.input_transcript.delta","event_id":format!("fixture-words-{n}"),
            "delta":"What time is it?","start_ms":start_ms,"end_ms":end_ms}),
        json!({"type":"session.delegation.created","event_id":format!("fixture-help-{n}"),
            "offset_ms":end_ms,
            "delegation":{"id":format!("fixture-delegation-{n}"),"type":"delegation",
                "target":"client"}}),
    ]
    .map(|event| LiveEvent::Other {
        kind: event["type"].as_str().unwrap().to_owned(),
        event,
    })
}

pub struct Adapter {
    vendor: Arc<RwLock<RecordingVendor>>,
    clock: PeerClock,
    connections: Arc<Connections>,
}

impl Adapter {
    pub fn new(fixtures: &Fixtures) -> Self {
        Self {
            vendor: fixtures.vendor.clone(),
            clock: fixtures.clock.clone(),
            connections: fixtures.openai_live.clone(),
        }
    }
}

fn unavailable() -> EngineFailure {
    EngineFailure::Classified {
        outcome: ClassifiedOutcome::Unavailable,
        message: "fixture vendor refused".into(),
        provider_code: None,
        retry_after_ms: None,
    }
}

#[async_trait]
impl OpenaiLiveEngine for Adapter {
    async fn create(&self, request: CreateRequest<'_>) -> Result<Created, CreateError> {
        let vendor = self.vendor.read().unwrap().clone();
        let (session_id, answer) = vendor
            .create_live_session(request.offer_sdp)
            .map_err(|_| CreateError::Refused(unavailable()))?;
        self.connections
            .created
            .lock()
            .unwrap()
            .insert(session_id.clone(), self.clock.now_ms());
        Ok(Created {
            session_id,
            answer_sdp: AnswerSdp::new(answer),
        })
    }

    async fn join(
        &self,
        request: JoinRequest<'_>,
    ) -> Result<Box<dyn LiveConnection>, EngineFailure> {
        let started = *self
            .connections
            .created
            .lock()
            .unwrap()
            .get(request.session_id)
            .ok_or_else(unavailable)?;
        let (events, receive) = mpsc::unbounded_channel();
        self.connections
            .events
            .lock()
            .unwrap()
            .insert(request.session_id.into(), events.clone());
        Ok(Box::new(Connection {
            events: receive,
            helped: 0,
            queued: VecDeque::new(),
            sender: Arc::new(Sender {
                vendor: self.vendor.read().unwrap().clone(),
                session_id: request.session_id.into(),
                started,
                clock: self.clock.clone(),
                connections: self.connections.clone(),
                events,
                next: Default::default(),
            }),
        }))
    }
}

struct Connection {
    events: mpsc::UnboundedReceiver<LiveEvent>,
    /// Requests for help delivered so far, which number their events.
    helped: u64,
    queued: VecDeque<LiveEvent>,
    sender: Arc<Sender>,
}

#[async_trait]
impl LiveConnection for Connection {
    fn sender(&self) -> Arc<dyn LiveSender> {
        self.sender.clone()
    }

    async fn next_event(&mut self) -> Option<LiveEvent> {
        loop {
            if let Some(event) = self.queued.pop_front() {
                return Some(event);
            }
            for _ in 0..self.sender.vendor.take_tool_calls(&self.sender.session_id) {
                self.queued.extend(help_events(self.helped));
                self.helped += 1;
            }
            if !self.queued.is_empty() {
                continue;
            }
            tokio::select! {
                event = self.events.recv() => return event,
                // The kit queues a request without waking anyone.
                _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {}
            }
        }
    }
}

struct Sender {
    vendor: RecordingVendor,
    session_id: String,
    started: u64,
    clock: PeerClock,
    connections: Arc<Connections>,
    events: mpsc::UnboundedSender<LiveEvent>,
    next: std::sync::atomic::AtomicU64,
}

impl Sender {
    /// The session ran from its create to now; any standby set for it is part of
    /// that time, the rest is active.
    fn measured_usage(&self) -> LiveUsage {
        let ms = self.clock.now_ms().saturating_sub(self.started);
        let paused_ms = self
            .connections
            .paused_ms
            .lock()
            .unwrap()
            .get(&self.session_id)
            .copied()
            .unwrap_or(0)
            .min(ms);
        LiveUsage {
            active_seconds: Some(seconds(ms - paused_ms)),
            paused_seconds: Some(if paused_ms == 0 {
                "0".into()
            } else {
                seconds(paused_ms)
            }),
            seconds: Some(seconds(ms)),
        }
    }
}

#[async_trait]
impl LiveSender for Sender {
    async fn send(&self, command: Command) -> Result<String, EngineFailure> {
        let n = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if command == Command::Close {
            self.vendor
                .close_live_session(&self.session_id)
                .map_err(|_| unavailable())?;
            let usage = scripted_usage(&self.vendor, &self.session_id)
                .unwrap_or_else(|| self.measured_usage());
            let _ = self.events.send(LiveEvent::Closed {
                reason: Some("close_requested".into()),
                usage: Some(usage),
            });
        }
        Ok(format!("fixture-event-{n}"))
    }
}
