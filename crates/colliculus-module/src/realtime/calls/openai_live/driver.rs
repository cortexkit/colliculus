//! What the server connection drives during a GPT-Live call: requests for
//! help (`session.delegation.created`) gathered from the person's words,
//! the voice's answers and notes sent back as thinking and commentary
//! appends, rejected appends retried once, and the Fonso's newer work sent
//! as background notes. One task per call reads the connection and sends
//! every append, so an append's event id is known before any error naming
//! it can be read.

use super::{
    checkpoint::Checkpoint,
    delegation::{self, Lookup},
    ending::{next_event, EndCause},
    lines::speaker,
    text, LiveCall, Outbound,
};
use crate::realtime::calls::{front, Calls, KeyUse};
use colliculus_core::{
    context::{Board, HeadSession, RecentLines, FRONT_RECENT_TOKENS},
    realtime::{OpenaiLiveChange, Record, Work},
};
use colliculus_engines::{
    engine::{ClassifiedOutcome, EngineFailure},
    openai::realtime_error_outcome,
    openai_live::{Command, LiveConnection, LiveEvent, LiveSender, LiveUsage, OpenaiLiveEngine},
};
use cortexkit_role_media::{
    errors::Refusal,
    realtime::{WatchEvent, WatchTool, WatchType},
};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

type Task<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// How long a request's text waits for the person's words that reach its
/// `offset_ms`, since transcript delivery can be uneven.
const GATHER_WAIT: Duration = Duration::from_millis(500);
/// Any append cancels the vendor's pending automatic acknowledgement ("Let me
/// check…"), so background appends wait this long after each new request.
const ACKNOWLEDGEMENT_WINDOW: Duration = Duration::from_secs(2);
/// The backstop for a missed wake of the Fonso's turns or board.
const REFRESH_BACKSTOP: Duration = Duration::from_secs(120);
/// With no transcript delta from either side for this long, the call ends.
const SILENCE: Duration = Duration::from_secs(60);
/// How long after the last delta a hand-off the Fonso hasn't answered yet
/// holds off the end for silence.
const HANDOFF_HOLD: Duration = Duration::from_secs(180);
/// How long a lost server connection is retried before the call ends.
const REJOIN_WINDOW: Duration = Duration::from_secs(10);
/// Every join replays the events of this window; a longer gap loses some.
const REPLAY_WINDOW: Duration = Duration::from_secs(3);
/// The event ids remembered to drop replayed events.
const SEEN_MAX: usize = 4_096;
/// A changed line gets one final checkpoint, without writing again in silence.
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(3);
/// A person's line ends when nothing more is heard for this long.
const LINE_GAP_MS: u64 = 1_500;
/// The person's words kept for the next request; older words are dropped.
const HEARD_MAX: usize = 2_000;
/// Opens each background note, so the voice can tell it from the person's
/// words and from its own.
const TAIL_HEADER: &str = "[your full self, since the call started]";

pub(super) const NOTHING_NEW: &str = "Nothing new to pass on.";
/// Said instead of an answer that OpenAI rejected both whole and in halves.
pub(super) const LOOKUP_FAILED: &str = "I couldn't look that up just now.";
pub(super) const REPLY_IN_CHAT: &str = "The reply is in the chat.";
pub(super) const MISSED: &str =
    "Part of the conversation was missed. If the caller asked for something, ask them to say it again.";

/// One thinking or commentary append and what to do if OpenAI rejects it.
#[derive(Clone)]
pub(in crate::realtime::calls) struct Append {
    pub commentary: bool,
    pub delegation_id: Option<String>,
    pub text: String,
    pub retry: Retry,
}

#[derive(Clone, Copy)]
pub(in crate::realtime::calls) enum Retry {
    /// A rejection sends the text again once, as two halves. A rejected half
    /// of a commentary append is replaced by this line; without one it is
    /// dropped.
    Halves(Option<&'static str>),
    /// One of those halves; `group` names the pair, so the pair is replaced
    /// at most once.
    Half {
        fallback: Option<&'static str>,
        group: u64,
    },
    /// A fixed line or a replacement: dropped when rejected.
    Never,
}

impl Append {
    pub(super) fn fixed(commentary: bool, delegation_id: &str, text: impl Into<String>) -> Self {
        Self {
            commentary,
            delegation_id: Some(delegation_id.to_owned()),
            text: text.into(),
            retry: Retry::Never,
        }
    }
}

/// A fragment of the person's speech, kept until a request claims it.
struct Heard {
    start_ms: u64,
    end_ms: u64,
    text: String,
    /// Fragments with the same number form one line.
    line: u64,
}

#[derive(Default)]
struct Transcript {
    heard: VecDeque<Heard>,
    line: u64,
    last_end_ms: Option<u64>,
    voice_spoke: bool,
}

impl Transcript {
    fn input(&mut self, text: String, start_ms: u64, end_ms: u64) {
        // A line ends when the voice speaks in between, or after a pause.
        if self.voice_spoke
            || self
                .last_end_ms
                .is_some_and(|last| start_ms >= last.saturating_add(LINE_GAP_MS))
        {
            self.line += 1;
        }
        self.voice_spoke = false;
        self.last_end_ms = Some(self.last_end_ms.unwrap_or(0).max(end_ms));
        if self.heard.len() == HEARD_MAX {
            self.heard.pop_front();
        }
        self.heard.push_back(Heard {
            start_ms,
            end_ms,
            text,
            line: self.line,
        });
    }

    fn output(&mut self) {
        self.voice_spoke = true;
    }

    /// Whether the person's words are already heard up to `offset_ms`.
    fn reaches(&self, offset_ms: u64) -> bool {
        self.heard.iter().any(|heard| heard.end_ms >= offset_ms)
    }

    /// Takes the person's lines that started by `offset_ms`, in order. Later
    /// fragments stay for the next request.
    fn take(&mut self, offset_ms: u64) -> Vec<String> {
        let (taken, kept) = std::mem::take(&mut self.heard)
            .into_iter()
            .partition::<VecDeque<_>, _>(|heard| heard.start_ms <= offset_ms);
        self.heard = kept;
        let mut lines: Vec<(u64, String)> = Vec::new();
        for heard in taken {
            match lines.last_mut() {
                Some((line, text)) if *line == heard.line => text.push_str(&heard.text),
                _ => lines.push((heard.line, heard.text)),
            }
        }
        lines
            .into_iter()
            .map(|(_, text)| text.trim().to_owned())
            .filter(|text| !text.is_empty())
            .collect()
    }
}

/// A request for help whose text is still being gathered.
struct Gather {
    id: String,
    offset_ms: u64,
    deadline: Instant,
    ready: bool,
}

/// A request for help with the person's lines it carries.
pub(super) struct Request {
    pub id: String,
    pub lines: Vec<String>,
}

struct Refresh {
    recent: Option<(HeadSession, RecentLines)>,
    board: Option<Board>,
}

pub(super) struct Driver {
    service: Arc<Calls>,
    live: Arc<LiveCall>,
    /// For joining the session again after the connection is lost.
    engine: Arc<dyn OpenaiLiveEngine>,
    record: Record,
    session_id: String,
    sender: Arc<dyn LiveSender>,
    outbox: mpsc::UnboundedSender<Outbound>,
    inbox: mpsc::UnboundedReceiver<Outbound>,
    transcript: Transcript,
    checkpoint_due: Option<Instant>,
    next_checkpoint: Instant,
    saving: Option<Task<()>>,
    delegations: HashSet<String>,
    /// Event ids already read, oldest first, so a replayed event is dropped.
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
    /// When the last transcript delta from either side arrived.
    last_delta: Instant,
    /// What `session.closed` carried, once it came.
    closed: Option<Option<LiveUsage>>,
    /// OpenAI's last error about the account's credit, until the voice works again.
    billing: Option<EngineFailure>,
    gathers: VecDeque<Gather>,
    requests: VecDeque<Request>,
    asking: Option<Task<(Request, Lookup)>>,
    asks: u64,
    /// Appends sent and not yet acknowledged, by their event id.
    pending: HashMap<String, Append>,
    groups: u64,
    replaced: HashSet<u64>,
    /// Requests whose acknowledgement may still be pending, with the end of
    /// their window.
    windows: Vec<(String, Instant)>,
    held: VecDeque<Append>,
    /// Hand-off replies already said, normalized.
    spoken: Vec<String>,
    tail: front::Tail,
    board_asked: u64,
    refresh: Option<Task<Refresh>>,
    refresh_at: Instant,
}

impl Driver {
    pub(super) fn new(
        service: Arc<Calls>,
        live: Arc<LiveCall>,
        engine: Arc<dyn OpenaiLiveEngine>,
        record: Record,
        sender: Arc<dyn LiveSender>,
        outbox: mpsc::UnboundedSender<Outbound>,
        inbox: mpsc::UnboundedReceiver<Outbound>,
    ) -> Self {
        let tail = live.fork.current().tail;
        let (session_id, delegations) = match &record.work {
            Work::OpenaiLive(binding) => (
                binding
                    .attached
                    .as_ref()
                    .and_then(|attached| attached.vendor_session_id.clone())
                    .unwrap_or_default(),
                binding.delegations.iter().cloned().collect(),
            ),
            _ => Default::default(),
        };
        Self {
            service,
            live,
            engine,
            record,
            session_id,
            sender,
            outbox,
            inbox,
            transcript: Transcript::default(),
            checkpoint_due: None,
            next_checkpoint: Instant::now(),
            saving: None,
            delegations,
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
            last_delta: Instant::now(),
            closed: None,
            billing: None,
            gathers: VecDeque::new(),
            requests: VecDeque::new(),
            asking: None,
            asks: 0,
            pending: HashMap::new(),
            groups: 0,
            replaced: HashSet::new(),
            windows: Vec::new(),
            held: VecDeque::new(),
            spoken: Vec::new(),
            tail,
            board_asked: 0,
            refresh: None,
            refresh_at: Instant::now() + REFRESH_BACKSTOP,
        }
    }

    /// Drives the call until an end is decided, joining the session again
    /// when the connection is lost, then settles and commits that end.
    pub(super) async fn run(mut self, connection: Box<dyn LiveConnection>) {
        let mut connection = Some(connection);
        let mut causes = self.live.ending.causes();
        let mut rejoin: Option<Task<Option<Box<dyn LiveConnection>>>> = None;
        let mut lost_at = Instant::now();
        let cause = loop {
            if let Some(cause) = causes.borrow_and_update().clone() {
                break cause;
            }
            let deadline = self.deadline();
            let silence = self.silence_deadline();
            tokio::select! {
                _ = causes.changed() => {},
                event = next_event(&mut connection) => match event {
                    Some(LiveEvent::Other { kind, event }) => {
                        if self.fresh(&event) {
                            self.event(&kind, &event).await;
                        }
                    }
                    Some(LiveEvent::Closed { reason, usage }) => {
                        self.closed = Some(usage);
                        self.live.ending.request(EndCause::VendorClosed(reason));
                    }
                    None => {
                        self.lost();
                        connection = None;
                        lost_at = Instant::now();
                        rejoin = Some(self.rejoin());
                    }
                },
                joined = wait(&mut rejoin) => {
                    rejoin = None;
                    match joined {
                        Some(joined) => {
                            self.rejoined(joined.sender(), lost_at.elapsed()).await;
                            connection = Some(joined);
                        }
                        // A withdrawn catalog also refuses the key to rejoin.
                        None if self.service.inputs.catalog.withdrawn() => {
                            self.live.ending.request(EndCause::CatalogWithdrawn);
                        }
                        None => self.live.ending.request(EndCause::ConnectionLost),
                    }
                }
                Some(outbound) = self.inbox.recv() => self.outbound(outbound).await,
                _ = self.live.context_wake.notified() => self.schedule_refresh(false),
                refresh = wait(&mut self.refresh) => {
                    self.refresh = None;
                    self.refreshed(refresh).await;
                    self.schedule_refresh(false);
                }
                (request, lookup) = wait(&mut self.asking) => {
                    self.asking = None;
                    self.looked(request, lookup).await;
                    self.next_ask();
                }
                () = wait(&mut self.saving) => self.saving = None,
                _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    self.tick().await;
                }
                _ = tokio::time::sleep_until(silence.unwrap_or_else(Instant::now)), if silence.is_some() => {
                    if self.silence_deadline().is_some_and(|due| Instant::now() >= due) {
                        self.live.ending.request(EndCause::Silence);
                    }
                }
            }
        };
        self.finish(connection, cause).await;
    }

    /// Stops the call's work, settles the end and commits it.
    async fn finish(mut self, connection: Option<Box<dyn LiveConnection>>, cause: EndCause) {
        self.live.stop.send_replace(true);
        self.asking = None;
        self.refresh = None;
        let service = self.service.clone();
        let live = self.live.clone();
        let record = self.record.clone();
        let closed = self.closed.take();
        let settled = service
            .settle_openai_live(
                &record,
                &live.ending,
                &cause,
                connection,
                closed,
                // Late deltas still belong to the end-of-call transcript.
                &mut |kind, event| {
                    if self.fresh(event) {
                        self.heard(kind, event);
                    }
                },
            )
            .await;
        // Someone who hangs up has ended the call themselves. Every other end
        // that follows the credit running out follows from it.
        let cause = match self.billing.take() {
            Some(error) if !matches!(cause, EndCause::Phone) => EndCause::Billing(error),
            _ => cause,
        };
        let transcript = live.checkpoint.end_transcript();
        service
            .commit_openai_live_end(&record, &live.ending, &cause, settled, transcript)
            .await;
    }

    /// Whether an event is new: replays after a join keep their event id.
    /// Events without one are always new.
    fn fresh(&mut self, event: &Value) -> bool {
        let Some(id) = event.get("event_id").and_then(Value::as_str) else {
            return true;
        };
        if !self.seen.insert(id.to_owned()) {
            return false;
        }
        self.seen_order.push_back(id.to_owned());
        if self.seen_order.len() > SEEN_MAX {
            if let Some(oldest) = self.seen_order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        true
    }

    fn lost(&self) {
        tracing::warn!(
            call_id = self.live.call_id,
            code = "connection_lost",
            "GPT-Live server connection lost"
        );
    }

    /// Joins the session again, within [`REJOIN_WINDOW`], with the record's
    /// newest admission.
    fn rejoin(&self) -> Task<Option<Box<dyn LiveConnection>>> {
        let service = self.service.clone();
        let engine = self.engine.clone();
        let record = self.record.clone();
        let session_id = self.session_id.clone();
        Box::pin(async move {
            let call_id = record.usage.call_id.as_deref().unwrap_or_default();
            let record = service
                .store
                .openai_live_binding(&record.usage.principal, call_id)
                .ok()
                .flatten()
                .unwrap_or(record);
            service
                .connect_openai_live(
                    &record,
                    &engine,
                    &session_id,
                    REJOIN_WINDOW,
                    KeyUse::Running,
                )
                .await
                .ok()
        })
    }

    /// After a gap longer than the replay window, the voice is told that it
    /// may have missed a request.
    async fn rejoined(&mut self, sender: Arc<dyn LiveSender>, gap: Duration) {
        tracing::info!(
            call_id = self.live.call_id,
            gap_ms = gap.as_millis() as u64,
            "GPT-Live server connection joined again"
        );
        *self.live.sender.lock().unwrap() = Some(sender.clone());
        self.sender = sender;
        if gap > REPLAY_WINDOW {
            self.send(Append {
                commentary: false,
                delegation_id: None,
                text: MISSED.into(),
                retry: Retry::Never,
            })
            .await;
        }
    }

    /// When silence ends the call: [`SILENCE`] after the last delta, or
    /// [`HANDOFF_HOLD`] after it while a hand-off waits for its answer. A
    /// lookup in progress holds it off until the lookup ends.
    fn silence_deadline(&self) -> Option<Instant> {
        if self.asking.is_some() || !self.requests.is_empty() || !self.gathers.is_empty() {
            return None;
        }
        let hold = if self.live.unanswered.lock().unwrap().is_empty() {
            SILENCE
        } else {
            HANDOFF_HOLD
        };
        Some(self.last_delta + hold)
    }

    fn closing(&self) -> bool {
        *self.live.stop.borrow() || self.live.ending.decided()
    }

    fn deadline(&self) -> Option<Instant> {
        let gather = self
            .gathers
            .front()
            .filter(|gather| !gather.ready)
            .map(|gather| gather.deadline);
        let window = (!self.held.is_empty())
            .then(|| self.windows.iter().map(|(_, until)| *until).min())
            .flatten();
        let refresh = self.refresh.is_none().then_some(self.refresh_at);
        let checkpoint = self
            .saving
            .is_none()
            .then_some(self.checkpoint_due)
            .flatten();
        [gather, window, refresh, checkpoint]
            .into_iter()
            .flatten()
            .min()
    }

    async fn tick(&mut self) {
        let now = Instant::now();
        if self.saving.is_none() && self.checkpoint_due.is_some_and(|due| now >= due) {
            self.checkpoint_due = None;
            self.next_checkpoint = now + CHECKPOINT_INTERVAL;
            let save = Checkpoint::save_words(self.service.clone(), self.live.clone());
            self.saving = Some(Box::pin(async move {
                let _ = save.await;
            }));
        }
        self.gather().await;
        if !self.held.is_empty() {
            self.windows.retain(|(_, until)| *until > now);
            for append in std::mem::take(&mut self.held) {
                if self.held_back(&append) {
                    self.held.push_back(append);
                } else {
                    self.transmit(append).await;
                }
            }
        }
        if self.refresh.is_none() && now >= self.refresh_at {
            self.schedule_refresh(true);
        }
    }

    async fn event(&mut self, kind: &str, event: &Value) {
        self.heard(kind, event);
        match kind {
            "session.input_transcript.delta" => {
                let (Some(text), Some(start_ms), Some(end_ms)) = (
                    event.get("delta").and_then(Value::as_str),
                    event.get("start_ms").and_then(Value::as_u64),
                    event.get("end_ms").and_then(Value::as_u64),
                ) else {
                    return;
                };
                self.transcript.input(text.to_owned(), start_ms, end_ms);
                for gather in &mut self.gathers {
                    gather.ready |= end_ms >= gather.offset_ms;
                }
                self.gather().await;
            }
            "session.output_transcript.delta" => {
                self.transcript.output();
                for gather in &mut self.gathers {
                    gather.ready = true;
                }
                self.gather().await;
            }
            "session.usage.updated" => {
                if let Err(error) = self.service.keep_openai_live_usage(&self.record, event) {
                    self.storage_failed(error);
                }
            }
            "session.delegation.created" => self.delegation(event).await,
            "session.thinking.appended" | "session.commentary.appended" => {
                if let Some(id) = event.get("client_event_id").and_then(Value::as_str) {
                    self.pending.remove(id);
                }
            }
            "error" => self.error(event).await,
            _ => {}
        }
    }

    /// Both sides' transcript deltas, for the end-of-call transcript and the
    /// silence timer.
    fn heard(&mut self, kind: &str, event: &Value) {
        let Some(voice) = speaker(kind) else { return };
        self.last_delta = Instant::now();
        if voice {
            self.billing = None;
        }
        if let Some(switched) = self.live.checkpoint.heard(voice, event) {
            self.checkpoint_changed(switched);
        }
    }

    fn checkpoint_changed(&mut self, switched: bool) {
        let now = Instant::now();
        if switched {
            self.checkpoint_due = Some(now);
        } else {
            self.checkpoint_due
                .get_or_insert(now.max(self.next_checkpoint));
        }
    }

    fn storage_failed(&self, error: Refusal) {
        tracing::warn!(
            call_id = self.live.call_id,
            code = "storage_unavailable",
            "GPT-Live call progress not saved"
        );
        self.live.ending.request(EndCause::storage(error));
    }

    async fn delegation(&mut self, event: &Value) {
        let id = event
            .pointer("/delegation/id")
            .and_then(Value::as_str)
            .filter(|id| (1..=256).contains(&id.len()));
        let (Some(id), Some(offset_ms)) = (id, event.get("offset_ms").and_then(Value::as_u64))
        else {
            return;
        };
        // A request already seen (replayed after a re-join) is acted on once.
        if !self.delegations.insert(id.to_owned()) {
            return;
        }
        match self.service.store.change_openai_live(
            &self.record.usage.record_id,
            OpenaiLiveChange::Delegation(id),
        ) {
            Ok(_) => {}
            Err(error) if error.code == "call_id_reuse" => return,
            Err(error) => {
                self.storage_failed(error);
                return;
            }
        }
        let now = Instant::now();
        self.windows.retain(|(_, until)| *until > now);
        self.windows
            .push((id.to_owned(), now + ACKNOWLEDGEMENT_WINDOW));
        self.gathers.push_back(Gather {
            id: id.to_owned(),
            offset_ms,
            deadline: now + GATHER_WAIT,
            ready: self.transcript.reaches(offset_ms),
        });
        self.gather().await;
    }

    /// Gathers the text of each waiting request, in arrival order, once its
    /// words are in or its wait is over.
    async fn gather(&mut self) {
        let now = Instant::now();
        while self
            .gathers
            .front()
            .is_some_and(|gather| gather.ready || now >= gather.deadline)
        {
            let gather = self.gathers.pop_front().unwrap();
            let lines = self.transcript.take(gather.offset_ms);
            if lines.is_empty() {
                self.log(&gather.id, "nothing_new");
                self.send(Append::fixed(false, &gather.id, NOTHING_NEW))
                    .await;
                continue;
            }
            if self.live.checkpoint.claim(&gather.id, gather.offset_ms) {
                self.checkpoint_changed(false);
            }
            self.requests.push_back(Request {
                id: gather.id,
                lines,
            });
            self.next_ask();
        }
    }

    /// Starts the next quick question when none is running: one at a time,
    /// in arrival order.
    fn next_ask(&mut self) {
        if self.asking.is_some() || self.closing() {
            return;
        }
        let Some(request) = self.requests.pop_front() else {
            return;
        };
        self.watch(WatchTool::Ask);
        self.asks += 1;
        let ask_id = format!("{}/{}", self.live.record_id, self.asks);
        let (service, live) = (self.service.clone(), self.live.clone());
        self.asking = Some(Box::pin(async move {
            let words = request.lines.join("\n");
            let lookup = delegation::lookup(&service, &live.fork, &ask_id, &words).await;
            (request, lookup)
        }));
    }

    async fn looked(&mut self, request: Request, lookup: Lookup) {
        match lookup {
            Lookup::Answer(answer) => {
                self.log(&request.id, "answered");
                for piece in text::split(&answer) {
                    self.send(Append {
                        commentary: true,
                        delegation_id: Some(request.id.clone()),
                        text: piece,
                        retry: Retry::Halves(Some(LOOKUP_FAILED)),
                    })
                    .await;
                }
            }
            // A question the quick copy couldn't answer is one for the Fonso.
            Lookup::Failed | Lookup::NeedsFonso => {
                let failed = matches!(lookup, Lookup::Failed);
                self.log(
                    &request.id,
                    if failed { "lookup_failed" } else { "hand_off" },
                );
                self.watch(WatchTool::HandOff);
                delegation::hand_off(&self.service, &self.live, &self.outbox, request);
            }
        }
    }

    async fn outbound(&mut self, outbound: Outbound) {
        match outbound {
            Outbound::Append(append) => self.send(append).await,
            Outbound::Reply {
                delegation_id,
                text,
                said,
                progress,
            } => {
                if progress
                    .is_some_and(|note| self.live.replies.lock().unwrap().is_out_of_date(&note))
                {
                    return;
                }
                let text = text::normalized(&text);
                if !text.is_empty() {
                    self.spoken.push(text);
                }
                for piece in text::split(&said) {
                    self.send(Append {
                        commentary: true,
                        delegation_id: Some(delegation_id.clone()),
                        text: piece,
                        retry: Retry::Halves(Some(REPLY_IN_CHAT)),
                    })
                    .await;
                }
            }
        }
    }

    /// Thinking appends wait out every other request's acknowledgement
    /// window; commentary and appends on the request's own id never wait.
    fn held_back(&self, append: &Append) -> bool {
        let now = Instant::now();
        !append.commentary
            && self.windows.iter().any(|(id, until)| {
                *until > now && append.delegation_id.as_deref() != Some(id.as_str())
            })
    }

    async fn send(&mut self, append: Append) {
        if self.closing() {
            return;
        }
        if self.held_back(&append) {
            self.held.push_back(append);
            return;
        }
        self.transmit(append).await;
    }

    async fn transmit(&mut self, append: Append) {
        if self.closing() {
            return;
        }
        let delegation_id = append.delegation_id.clone();
        let content = append.text.clone();
        let command = if append.commentary {
            Command::Commentary {
                delegation_id,
                content,
            }
        } else {
            Command::Thinking {
                delegation_id,
                content,
            }
        };
        match self.sender.send(command).await {
            Ok(event_id) => {
                self.pending.insert(event_id, append);
            }
            Err(_) => {
                tracing::warn!(
                    call_id = self.live.call_id,
                    code = "send_failed",
                    "GPT-Live append not sent"
                );
            }
        }
    }

    /// A vendor error. One about the account's credit is remembered, because the
    /// call may end from it without another word about the reason. One naming an
    /// append retries that once in halves, then replaces or drops it. Only the
    /// code is logged, never the text.
    async fn error(&mut self, event: &Value) {
        let error = event.get("error").unwrap_or(&Value::Null);
        let code = error
            .get("code")
            .and_then(Value::as_str)
            .filter(|code| code.len() <= 64)
            .unwrap_or("unknown");
        let append = error
            .get("client_event_id")
            .and_then(Value::as_str)
            .and_then(|id| self.pending.remove(id));
        tracing::warn!(call_id = self.live.call_id, code, "GPT-Live vendor error");
        if realtime_error_outcome(Some(code)) == Some(ClassifiedOutcome::Billing) {
            self.billing = Some(EngineFailure::Classified {
                outcome: ClassifiedOutcome::Billing,
                message: String::new(),
                provider_code: Some(code.to_owned()),
                retry_after_ms: None,
            });
        }
        let Some(append) = append else {
            return;
        };
        if self.closing() {
            return;
        }
        match append.retry {
            Retry::Halves(fallback) => match text::halve(&append.text) {
                Some((first, second)) => {
                    self.groups += 1;
                    let group = self.groups;
                    for half in [first, second] {
                        self.send(Append {
                            text: half,
                            retry: Retry::Half { fallback, group },
                            ..append.clone()
                        })
                        .await;
                    }
                }
                None => self.replace(&append, fallback).await,
            },
            Retry::Half { fallback, group } => {
                if self.replaced.insert(group) {
                    self.replace(&append, fallback).await;
                }
            }
            Retry::Never => {}
        }
    }

    async fn replace(&mut self, append: &Append, fallback: Option<&'static str>) {
        if let (true, Some(line), Some(id)) =
            (append.commentary, fallback, append.delegation_id.as_deref())
        {
            self.send(Append::fixed(true, id, line)).await;
        }
    }

    fn watch(&self, tool: WatchTool) {
        let _ = self.live.events.send(
            WatchEvent::new(
                WatchType::ToolCall,
                self.live.call_id.clone(),
                self.service.now(),
            )
            .with_tool(tool),
        );
    }

    fn log(&self, delegation_id: &str, outcome: &'static str) {
        tracing::info!(
            call_id = self.live.call_id,
            delegation_id,
            outcome,
            "GPT-Live request for help"
        );
    }

    /// Reads the Fonso's newer turns and board after a wake, or on the
    /// backstop timer.
    fn schedule_refresh(&mut self, timer: bool) {
        if self.refresh.is_some() || self.closing() {
            return;
        }
        let turn = self.live.turn_dirty.swap(false, Ordering::AcqRel);
        let wake = self.live.board_wake.load(Ordering::Acquire);
        let board = wake > self.board_asked.max(self.tail.board_seq.unwrap_or(0));
        if !(turn || board || timer) {
            return;
        }
        self.board_asked = self.board_asked.max(wake);
        self.refresh_at = Instant::now() + REFRESH_BACKSTOP;
        let (read_recent, read_board) = (turn || timer, board || timer);
        let Some(directory) = self
            .service
            .front
            .as_ref()
            .map(|front| front.directory.clone())
        else {
            return;
        };
        let head = self.live.fork.head().target;
        let agent = self.live.fork.agent.clone();
        let call_id = self.live.call_id.clone();
        let timeout = self.service.timeout();
        self.refresh = Some(Box::pin(async move {
            let recent = async {
                if !read_recent {
                    return None;
                }
                match tokio::time::timeout(timeout, directory.recent(&head, FRONT_RECENT_TOKENS))
                    .await
                {
                    Ok(Ok(lines)) => Some((head, lines)),
                    _ => None,
                }
            };
            let board = async {
                if !read_board {
                    return None;
                }
                match tokio::time::timeout(timeout, directory.board(&agent, &call_id)).await {
                    Ok(Ok(board)) => Some(board),
                    _ => None,
                }
            };
            let (recent, board) = tokio::join!(recent, board);
            Refresh { recent, board }
        }));
    }

    /// Sends what is newer than the call already holds as one background
    /// note; nothing new sends nothing.
    async fn refreshed(&mut self, refresh: Refresh) {
        let mut parts = Vec::new();
        if let Some((head, recent)) = refresh.recent {
            // Message numbers compare only within one session; after the head
            // moved, start after the newest summary, as the call start does.
            let held = if self.tail.session.as_ref() == Some(&head) {
                self.tail.through
            } else {
                recent.summarized_through
            };
            let lines = text::drop_spoken(&recent.after(held), &self.spoken);
            if !lines.trim().is_empty() {
                parts.push(lines);
            }
            if recent.through_message.is_some() {
                self.tail.session = Some(head);
                self.tail.through = recent.through_message;
            }
        }
        if let Some(board) = refresh.board {
            if self
                .tail
                .board_seq
                .is_none_or(|held| board.board_seq > held)
            {
                parts.push(format!("Your board now:\n{}", board.render()));
                self.tail.board_seq = Some(board.board_seq);
            }
        }
        if parts.is_empty() {
            return;
        }
        let note = text::fit_note(&format!("{TAIL_HEADER}\n{}", parts.join("\n\n")));
        self.send(Append {
            commentary: false,
            delegation_id: None,
            text: note,
            retry: Retry::Halves(None),
        })
        .await;
    }
}

async fn wait<T>(task: &mut Option<Task<T>>) -> T {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}
