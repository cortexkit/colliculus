//! GPT-Live fixture vendor: sessions are created on, and closed at, the
//! kit's `RecordingVendor`. The server connection answers `session.close`
//! with `session.closed` carrying the seconds the session ran, in the shape
//! of OpenAI's Live docs (live-conv.md, "Usage and graceful close").

use super::*;
use colliculus_engines::{
    engine::{ClassifiedOutcome, EngineFailure},
    openai_live::*,
};
use cortexkit_role_media::describe::Kind;
use tokio::sync::mpsc;

pub fn is_live(engine: &Engine) -> bool {
    engine.kind == Kind::Realtime && engine.model == MODEL
}

pub struct Adapter {
    vendor: Arc<RwLock<RecordingVendor>>,
    clock: PeerClock,
    /// When each session was created, on the harness clock.
    created: Mutex<BTreeMap<String, u64>>,
}

impl Adapter {
    pub fn new(fixtures: &Fixtures) -> Self {
        Self {
            vendor: fixtures.vendor.clone(),
            clock: fixtures.clock.clone(),
            created: Mutex::default(),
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
        self.created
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
            .created
            .lock()
            .unwrap()
            .get(request.session_id)
            .ok_or_else(unavailable)?;
        let (events, receive) = mpsc::unbounded_channel();
        Ok(Box::new(Connection {
            events: receive,
            sender: Arc::new(Sender {
                vendor: self.vendor.read().unwrap().clone(),
                session_id: request.session_id.into(),
                started,
                clock: self.clock.clone(),
                events,
                next: Default::default(),
            }),
        }))
    }
}

struct Connection {
    events: mpsc::UnboundedReceiver<LiveEvent>,
    sender: Arc<Sender>,
}

#[async_trait]
impl LiveConnection for Connection {
    fn sender(&self) -> Arc<dyn LiveSender> {
        self.sender.clone()
    }

    async fn next_event(&mut self) -> Option<LiveEvent> {
        self.events.recv().await
    }
}

struct Sender {
    vendor: RecordingVendor,
    session_id: String,
    started: u64,
    clock: PeerClock,
    events: mpsc::UnboundedSender<LiveEvent>,
    next: std::sync::atomic::AtomicU64,
}

#[async_trait]
impl LiveSender for Sender {
    async fn send(&self, command: Command) -> Result<String, EngineFailure> {
        let n = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if command == Command::Close {
            self.vendor
                .close_live_session(&self.session_id)
                .map_err(|_| unavailable())?;
            let ms = self.clock.now_ms().saturating_sub(self.started);
            let seconds = format!("{}.{:03}", ms / 1_000, ms % 1_000);
            let _ = self.events.send(LiveEvent::Closed {
                reason: Some("close_requested".into()),
                usage: Some(LiveUsage {
                    active_seconds: Some(seconds.clone()),
                    paused_seconds: Some("0".into()),
                    seconds: Some(seconds),
                }),
            });
        }
        Ok(format!("fixture-event-{n}"))
    }
}
