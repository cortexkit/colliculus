//! Voice-front dispatch runs beside the receive loop, never inside its update wait.
//!
//! Runner replay can answer `fork_busy` while an earlier attempt is still running.
//! The runner-client policy replaces three independent 30-second waits with one
//! 45-second client deadline: wire attempts take at most 30 seconds, lost replies
//! get at most three attempts per id, and busy replay polls are spaced one second.
//! Dropping these futures at closing cancels local writes and outstanding work.
//! After the vendor session identity has been confirmed, no voice-front error
//! event ends the call by itself; a fatal vendor condition closes the connection.
//! Unlike the earlier rule, a missing client event id is not terminal. Dictation
//! errors and errors before the attach handshake confirms the minted session
//! identity remain terminal.

use super::*;
use crate::peers::{runner::RunnerError, PeerError};
use colliculus_core::context::{Board, HeadSession, RecentLines, FRONT_RECENT_TOKENS};
use colliculus_engines::engine::realtime::{CallSender, ClientEvent, FunctionCall, VendorError};
use cortexkit_role_llm_runner::fork_answer::{ForkAskRequest, ForkEffort, ForkFinish};
use std::{
    collections::{HashSet, VecDeque},
    future::Future,
    pin::Pin,
};

type Task<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub(super) async fn wait<T>(task: &mut Option<Task<T>>) -> T {
    match task {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

#[derive(Clone)]
pub(super) enum Write {
    Output {
        call: String,
        output: String,
    },
    Create {
        generation: u64,
        retry: bool,
    },
    /// New context for the voice, appended as one system message. `previous`
    /// is what the call held before it, restored if the vendor rejects the item
    /// so the next read offers the same lines again.
    Append {
        text: String,
        previous: front::Tail,
    },
    ReplyAppend(reply::Speech),
    ReplyResponse,
}

/// Opens each update appended to the conversation, so the voice can tell it
/// from the person's words and from its own.
const TAIL_HEADER: &str = "[your full self, since the call started]";
/// Opens each question the voice asks of its full half (the agent's own head
/// session, through a fork of it) when that session's runner cannot
/// run tools on a quick question. There any tool call ends the fork, so the
/// framing tells the model not to try, and it rides inside the question text
/// because such a runner refuses a separate framing member.
const ASK_FRAMING: &str = "You are answering your own voice on a live call. Answer in one to three plain spoken sentences, from what you know; don't run tools.";
/// Frames a quick question for a runner that can run read-only tools on it.
/// Unlike [`ASK_FRAMING`] it allows quick look-ups, because a tool call no
/// longer ends the fork, and it travels apart from the question so the runner
/// can place it as a system message after the head session's cached
/// conversation.
const ASK_FRAMING_WITH_TOOLS: &str = "You are answering your own voice on a live call. If what you already know answers it, answer at once. Otherwise look it up with the read-only tools available, keeping it quick. Answer in one to three plain spoken sentences.";
/// Tools a quick question asks to use, by the names the head session's model
/// sees.
/// The list is only a request: the runner runs a listed tool only when its
/// provider marks it read-only, and answers any other call with a fixed
/// refusal while the fork goes on, so a name a provider doesn't mark is
/// harmless.
const ASK_TOOLS: [&str; 10] = [
    "ctx_search",
    "ctx_expand",
    "read",
    "grep",
    "glob",
    "aft_search",
    "aft_outline",
    "aft_zoom",
    "aft_callgraph",
    "ast_grep_search",
];
/// The ask output when the full half did not answer within the ask deadline.
const ASK_TIMED_OUT: &str = "I couldn't get that in time";

pub(super) struct Refresh {
    call_id: String,
    recent: Option<(HeadSession, RecentLines)>,
    board: Option<Board>,
}

#[derive(Default)]
struct Response {
    calls: HashSet<String>,
    has_calls: bool,
    done: bool,
    continued: bool,
}

pub(super) struct AskResult {
    call: String,
    output: String,
    next_id: u64,
    abandoned: bool,
    answer: Option<String>,
}

pub(super) struct Runtime {
    sender: Option<Arc<dyn CallSender>>,
    agent: String,
    tail: front::Tail,
    /// The newest board wake already acted on, so a failed read is not
    /// repeated until a newer change or the backstop timer.
    board_asked: u64,
    context_at: u64,
    reply_append: Option<String>,
    reply_response: Option<String>,
    /// The person is speaking, between the vendor's speech start and stop.
    listening: bool,
    seen: HashSet<String>,
    tools: HashSet<String>,
    responses: HashMap<String, Response>,
    active: HashSet<String>,
    speaking: HashSet<String>,
    queue: VecDeque<Write>,
    sent: HashMap<String, Write>,
    asks: VecDeque<(String, String)>,
    next_id: u64,
    abandoned: bool,
    generation: u64,
    created_generation: Option<u64>,
    retry: Option<u64>,
    pub write: Option<Task<Result<(String, Write), ()>>>,
    pub ask: Option<Task<AskResult>>,
    pub refresh: Option<Task<Refresh>>,
    pub following: Option<Task<Option<front::Fork>>>,
    pub handoffs: handoffs::HandOffs,
    pub transcript: transcript::Transcript,
}

impl Runtime {
    pub fn response_active(&self) -> bool {
        !self.active.is_empty()
    }
    pub fn new(sender: Option<Arc<dyn CallSender>>, fork: Option<&front::Fork>, now: u64) -> Self {
        Self {
            sender,
            agent: fork.map(|f| f.agent.clone()).unwrap_or_default(),
            tail: fork.map(|f| f.tail.clone()).unwrap_or_default(),
            board_asked: 0,
            context_at: now.saturating_add(120_000),
            reply_append: None,
            reply_response: None,
            listening: false,
            seen: HashSet::new(),
            tools: HashSet::new(),
            responses: HashMap::new(),
            active: HashSet::new(),
            speaking: HashSet::new(),
            queue: VecDeque::new(),
            sent: HashMap::new(),
            asks: VecDeque::new(),
            next_id: 1,
            abandoned: false,
            generation: 0,
            created_generation: None,
            retry: None,
            write: None,
            ask: None,
            refresh: None,
            following: None,
            handoffs: handoffs::HandOffs::default(),
            transcript: transcript::Transcript::default(),
        }
    }

    pub fn activity(&self) -> bool {
        !self.tools.is_empty() || !self.speaking.is_empty()
    }

    pub fn advance(&mut self, service: &Arc<Calls>, live: &Arc<Live>, record: &Record) {
        let Some(sender) = self.sender.clone() else {
            return;
        };
        for (call, output) in self.handoffs.advance(live, record, &mut self.transcript) {
            self.output(call, output);
        }
        if self.ask.is_none() {
            if let Some((call, question)) = self.asks.pop_front() {
                let service = service.clone();
                let live = live.clone();
                let call_id = record.usage.call_id.clone().unwrap();
                let agent = self.agent.clone();
                let next = self.next_id;
                let abandoned = self.abandoned;
                self.ask = Some(Box::pin(async move {
                    ask(
                        service, live, agent, call_id, call, question, next, abandoned,
                    )
                    .await
                }));
            }
        }
        if self.refresh.is_none() {
            self.schedule_refresh(service, live, record);
        }
        if self.write.is_none() {
            self.continue_response();
            if let Some(write) = self.queue.pop_front() {
                self.start_write(sender, service, record, write);
            }
        }
    }

    pub fn reply_ready(&self, live: &Live) -> bool {
        self.sender.is_some()
            && self.write.is_none()
            && self.queue.is_empty()
            && self.active.is_empty()
            && self.reply_response.is_none()
            && self.tools.is_empty()
            && !self.listening
            && (self.reply_append.is_some() || !live.replies.lock().unwrap().pending.is_empty())
    }

    pub fn start_reply(&mut self, service: &Calls, live: &Live, record: &Record) {
        let write = if self.reply_append.take().is_some() {
            Write::ReplyResponse
        } else {
            let Some(speech) = live.replies.lock().unwrap().pending.pop_front() else {
                return;
            };
            tracing::info!(
                call_id = %live.log.call_id,
                agent_id = %self.agent,
                retried = speech.retried,
                "voice reply spoken"
            );
            Write::ReplyAppend(speech)
        };
        self.start_write(
            self.sender.as_ref().unwrap().clone(),
            service,
            record,
            write,
        );
    }

    fn start_write(
        &mut self,
        sender: Arc<dyn CallSender>,
        service: &Calls,
        record: &Record,
        write: Write,
    ) {
        let event = match &write {
            Write::Output { call, output } => ClientEvent::FunctionOutput {
                call_id: call.clone(),
                output: output.clone(),
            },
            Write::Create { .. } | Write::ReplyResponse => ClientEvent::ResponseCreate,
            Write::Append { text, .. } => ClientEvent::SystemMessage { text: text.clone() },
            Write::ReplyAppend(speech) => ClientEvent::SystemMessage {
                text: speech.text.clone(),
            },
        };
        let timeout = service.timeout();
        let call_id = record.usage.call_id.clone().unwrap();
        let agent_id = self.agent.clone();
        self.write = Some(Box::pin(async move {
            let started = tokio::time::Instant::now();
            let result = tokio::time::timeout(timeout, sender.send(event)).await;
            if let Write::Append { .. } = &write {
                match &result {
                    Ok(Ok(_)) => tracing::info!(
                        call_id,
                        agent_id,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "voice context refresh applied"
                    ),
                    _ => tracing::warn!(
                        call_id,
                        agent_id,
                        reason = if result.is_err() {
                            "timeout"
                        } else {
                            "vendor_send_failed"
                        },
                        "voice context refresh failed"
                    ),
                }
            }
            let id = result.map_err(|_| ())?.map_err(|_| ())?;
            Ok((id, write))
        }));
    }

    fn continue_response(&mut self) {
        if !self.active.is_empty() || !self.queue.is_empty() {
            return;
        }
        let mut ready = false;
        for response in self.responses.values_mut() {
            if response.done
                && !response.continued
                && response.has_calls
                && response.calls.is_empty()
            {
                response.continued = true;
                ready = true;
            }
        }
        if ready {
            self.queue.push_back(Write::Create {
                generation: self.generation,
                retry: false,
            });
        } else if let Some(generation) = self.retry.take() {
            if self
                .created_generation
                .is_none_or(|created| created < generation)
            {
                self.queue.push_back(Write::Create {
                    generation,
                    retry: true,
                });
            }
        }
    }

    pub fn written(&mut self, id: String, write: Write) {
        self.write = None;
        match &write {
            Write::Output { call, .. } => {
                self.tools.remove(call);
                for response in self.responses.values_mut() {
                    response.calls.remove(call);
                }
                self.generation += 1;
            }
            Write::ReplyAppend(_) => self.reply_append = Some(id.clone()),
            Write::ReplyResponse => self.reply_response = Some(id.clone()),
            Write::Append { .. } | Write::Create { .. } => {}
        }
        self.sent.insert(id, write);
    }

    pub fn answered(&mut self, result: AskResult) {
        self.ask = None;
        self.next_id = result.next_id;
        self.abandoned = result.abandoned;
        self.transcript.answer(&result.call, result.answer);
        self.output(result.call, result.output);
    }

    pub fn followed(
        &mut self,
        service: &Arc<Calls>,
        live: &Arc<Live>,
        call: String,
        outcome: handoffs::Outcome,
    ) {
        self.handoffs.finished(&call, &outcome);
        match outcome {
            handoffs::Outcome::Clean => {
                self.context_at = 0;
                if self.following.is_none() {
                    self.following = Some(Box::pin(front::refresh(
                        service.clone(),
                        live.clone(),
                        self.agent.clone(),
                    )));
                }
            }
            handoffs::Outcome::Unobservable => live
                .refresh_on_ask
                .store(true, std::sync::atomic::Ordering::SeqCst),
            _ => {}
        }
    }

    pub fn close(&mut self, live: &Live) {
        let mut replies = live.replies.lock().unwrap();
        live.closing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        replies.pending.clear();
        drop(replies);
        self.ask = None;
        self.write = None;
        self.refresh = None;
        self.following = None;
        self.handoffs.close();
    }

    fn schedule_refresh(&mut self, service: &Arc<Calls>, live: &Arc<Live>, record: &Record) {
        use std::sync::atomic::Ordering;
        let now = service.now();
        let turn = live.turn_dirty.swap(false, Ordering::AcqRel);
        let wake = live.board_wake.load(Ordering::Acquire);
        let board = wake > self.board_asked.max(self.tail.board_seq.unwrap_or(0));
        let timer = now >= self.context_at;
        if !(turn || board || timer) {
            return;
        }
        self.board_asked = self.board_asked.max(wake);
        self.context_at = now.saturating_add(120_000);
        // The backstop timer covers a missed wake of either kind.
        let (read_recent, read_board) = (turn || timer, board || timer);
        let head = live
            .target
            .lock()
            .unwrap()
            .as_ref()
            .map(|fork| fork.target.clone());
        let directory = service.front.as_ref().map(|front| front.directory.clone());
        let timeout = service.timeout();
        let agent = self.agent.clone();
        let call_id = record.usage.call_id.clone().unwrap();
        self.refresh = Some(Box::pin(async move {
            tracing::info!(
                call_id,
                agent_id = agent,
                trigger = if timer && !(turn || board) {
                    "timer"
                } else {
                    "wake"
                },
                "voice context refresh started"
            );
            let failed = |part: &str, reason: &str| {
                tracing::warn!(
                    call_id,
                    agent_id = agent,
                    part,
                    reason,
                    "voice context refresh failed"
                );
            };
            let recent = async {
                let (Some(directory), Some(head)) = (&directory, head) else {
                    return None;
                };
                if !read_recent {
                    return None;
                }
                match tokio::time::timeout(timeout, directory.recent(&head, FRONT_RECENT_TOKENS))
                    .await
                {
                    Ok(Ok(lines)) => Some((head, lines)),
                    Ok(Err(error)) => {
                        failed("recent", error.reason());
                        None
                    }
                    Err(_) => {
                        failed("recent", "timeout");
                        None
                    }
                }
            };
            let board = async {
                let directory = directory.as_ref().filter(|_| read_board)?;
                match tokio::time::timeout(timeout, directory.board(&agent, &call_id)).await {
                    Ok(Ok(board)) => Some(board),
                    Ok(Err(error)) => {
                        failed("board", error.reason());
                        None
                    }
                    Err(_) => {
                        failed("board", "timeout");
                        None
                    }
                }
            };
            let (recent, board) = tokio::join!(recent, board);
            Refresh {
                call_id,
                recent,
                board,
            }
        }));
    }

    /// Append what is newer than the call already holds, as one item; nothing
    /// new appends nothing.
    pub fn refreshed(&mut self, refresh: Refresh) {
        self.refresh = None;
        let previous = self.tail.clone();
        let mut parts = Vec::new();
        if let Some((head, recent)) = refresh.recent {
            // Message numbers compare only within one session. After the head
            // moved, or when the call-start read failed, start after the newest
            // summary, as the call-start pack does.
            let held = if self.tail.session.as_ref() == Some(&head) {
                self.tail.through
            } else {
                recent.summarized_through
            };
            let lines = recent.after(held);
            if !lines.is_empty() {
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
            tracing::info!(
                call_id = refresh.call_id,
                agent_id = self.agent,
                "voice context refresh found nothing new"
            );
            return;
        }
        self.queue.push_back(Write::Append {
            text: format!("{TAIL_HEADER}\n{}", parts.join("\n\n")),
            previous,
        });
    }

    fn output(&mut self, call: String, output: impl Into<String>) {
        self.queue.push_back(Write::Output {
            call,
            output: output.into(),
        });
    }

    pub fn update(&mut self, update: &CallUpdate, live: &Live, call_id: &str, now: u64) -> bool {
        self.transcript.observe(update);
        match update {
            CallUpdate::VendorError(error) => return self.error(error, live),
            _ if self.sender.is_none() => return true,
            CallUpdate::FunctionCall(call) => self.dispatch(call, live, call_id, now),
            CallUpdate::ResponseCreated { response_id } => {
                self.reply_response = None;
                self.active.insert(response_id.clone());
                self.created_generation = Some(self.generation);
            }
            CallUpdate::ResponseDone { response_id, .. } => {
                self.active.remove(response_id);
                self.responses.entry(response_id.clone()).or_default().done = true;
            }
            CallUpdate::FrontSpeechStarted { response_id } => {
                self.speaking.insert(response_id.clone());
            }
            CallUpdate::FrontSpeechStopped { response_id } => {
                self.speaking.remove(response_id);
            }
            CallUpdate::SpeechStarted => self.listening = true,
            CallUpdate::SpeechStopped => self.listening = false,
            _ => {}
        }
        true
    }

    fn dispatch(&mut self, call: &FunctionCall, live: &Live, call_id: &str, now: u64) {
        if !self.seen.insert(call.call_id.clone()) {
            return;
        }
        if call.name == "wait_for_user" {
            // A deliberate silence: answer the call so the conversation stays
            // well formed, but start no response, so the voice says nothing.
            self.output(call.call_id.clone(), "");
            return;
        }
        let response = self.responses.entry(call.response_id.clone()).or_default();
        response.calls.insert(call.call_id.clone());
        response.has_calls = true;
        response.continued = false;
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Ask {
            question: String,
        }
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct HandOff {}
        let tool = match call.name.as_str() {
            "ask" => serde_json::from_str::<Ask>(&call.arguments)
                .ok()
                .filter(|a| !a.question.is_empty())
                .map(|a| {
                    self.transcript.ask(&call.call_id, &a.question);
                    self.asks.push_back((call.call_id.clone(), a.question));
                    WatchTool::Ask
                }),
            "hand_off" => serde_json::from_str::<HandOff>(&call.arguments)
                .ok()
                .map(|_| {
                    self.transcript.handoff(&call.call_id);
                    self.handoffs
                        .dispatch(call.call_id.clone(), &self.transcript);
                    WatchTool::HandOff
                }),
            _ => None,
        };
        if let Some(tool) = tool {
            self.tools.insert(call.call_id.clone());
            let _ = live
                .events
                .send(WatchEvent::new(WatchType::ToolCall, call_id.into(), now).with_tool(tool));
        } else {
            self.output(call.call_id.clone(), "could not do that");
        }
    }

    fn error(&mut self, error: &VendorError, live: &Live) -> bool {
        if self.sender.is_none() {
            return false;
        }
        let Some(id) = error.event_id.as_ref() else {
            return true;
        };
        if let Some(write) = self.sent.remove(id) {
            match write {
                Write::Create {
                    generation,
                    retry: false,
                } => self.retry = Some(generation),
                Write::Append { previous, .. } => self.tail = previous,
                Write::ReplyAppend(mut speech) => {
                    // The vendor does not confirm the reply was appended, so a
                    // response may start before a late rejection arrives.
                    self.reply_append.take_if(|waiting| waiting == id);
                    let mut replies = live.replies.lock().unwrap();
                    let superseded = replies.superseded(&speech);
                    let will_retry = !speech.retried && !superseded;
                    if will_retry {
                        speech.retried = true;
                        replies.pending.push_front(speech);
                    }
                    drop(replies);
                    tracing::warn!(
                        call_id = %live.log.call_id,
                        will_retry,
                        superseded,
                        "voice reply write rejected"
                    );
                }
                // Another response can already see the appended reply.
                Write::ReplyResponse => {
                    self.reply_response.take_if(|waiting| waiting == id);
                }
                _ => {}
            }
        }
        true
    }
}

pub(super) fn refusal_code(error: &RunnerError) -> Option<&str> {
    match error {
        RunnerError::Peer(PeerError::Refused(value)) => {
            value.get("code").and_then(serde_json::Value::as_str)
        }
        _ => None,
    }
}

pub(super) fn error_kind(error: &RunnerError) -> &str {
    refusal_code(error).unwrap_or(match error {
        RunnerError::Peer(PeerError::Unavailable) => "transport_unavailable",
        RunnerError::Peer(PeerError::InvalidReply) => "invalid_reply",
        RunnerError::Peer(PeerError::Refused(_)) => "runner_refused",
        RunnerError::Timeout => "timeout",
        RunnerError::Undeclared => "undeclared",
    })
}

pub(super) fn quick_question(
    fork: &front::Fork,
    id: &str,
    question: &str,
) -> (ForkAskRequest, bool) {
    // Runners without the tools group refuse these members, so put the
    // framing inside the question when the runner cannot accept it separately.
    let tools = fork
        .description
        .declares(cortexkit_role_llm_runner::capabilities::FORK_TOOLS);
    let mut request = if tools {
        let mut request = ForkAskRequest::new(&fork.id, id, question);
        request.framing = Some(ASK_FRAMING_WITH_TOOLS.into());
        request.allowed_tools = Some(ASK_TOOLS.iter().map(|&name| name.into()).collect());
        request
    } else {
        ForkAskRequest::new(&fork.id, id, format!("{ASK_FRAMING}\n{question}"))
    };
    if fork
        .description
        .declares(cortexkit_role_llm_runner::capabilities::FORK_EFFORT)
    {
        request.effort = Some(ForkEffort::Low);
    }
    (request, tools)
}

#[allow(clippy::too_many_arguments)]
async fn ask(
    service: Arc<Calls>,
    live: Arc<Live>,
    agent: String,
    call_id: String,
    call: String,
    question: String,
    mut next_id: u64,
    was_abandoned: bool,
) -> AskResult {
    let mut result = AskResult {
        call,
        output: "could not look that up".into(),
        next_id,
        abandoned: false,
        answer: None,
    };
    struct InFlight(Arc<Calls>, Arc<Live>);
    impl Drop for InFlight {
        fn drop(&mut self) {
            front::asked(&self.0, &self.1);
        }
    }
    let _in_flight = InFlight(service.clone(), live.clone());
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(45);
    if live
        .refresh_on_ask
        .swap(false, std::sync::atomic::Ordering::SeqCst)
    {
        let _ = tokio::time::timeout_at(
            deadline,
            front::refresh(service.clone(), live.clone(), agent.clone()),
        )
        .await;
    }
    let mut recovered = false;
    loop {
        let mut fork = front::for_ask(&service, &live);
        if fork.is_none() {
            if recovered {
                break;
            }
            recovered = true;
            match tokio::time::timeout_at(
                deadline,
                front::refresh(service.clone(), live.clone(), agent.clone()),
            )
            .await
            {
                Ok(Some(_)) => {
                    fork = front::for_ask(&service, &live);
                }
                _ => break,
            }
        }
        let Some(fork) = fork else {
            break;
        };
        let id = format!("{call_id}/{next_id}");
        next_id += 1;
        let (request, tools) = quick_question(&fork, &id, &question);
        tracing::info!(
            call_id,
            agent_id = agent,
            ask_id = id,
            fork_id = fork.id,
            tools,
            "voice quick question asked"
        );
        let mut attempts = 0;
        let mut sent = false;
        let mut recover = false;
        let mut reason = "timeout".to_owned();
        loop {
            if tokio::time::Instant::now() >= deadline {
                result.abandoned = true;
                break;
            }
            let reply = tokio::time::timeout_at(
                deadline.min(tokio::time::Instant::now() + Duration::from_secs(30)),
                // The runner refuses reuse of an ask ID with a different effort,
                // framing or tool list. Reuse the request so retries keep all unchanged.
                fork.runner.fork_ask(request.clone()),
            )
            .await;
            match reply {
                Ok(Ok(reply)) => {
                    let effort_applied = reply.effort_applied.map(|effort| match effort {
                        ForkEffort::Low => "low",
                        ForkEffort::Medium => "medium",
                        ForkEffort::High => "high",
                        _ => "unknown",
                    });
                    let finish = reply.finish.as_str().to_owned();
                    // Only a runner given no tools ends the fork on a tool call;
                    // with a tool list the fork stays open and is ended as usual.
                    if reply.finish == ForkFinish::ToolCallRefused && !tools {
                        let mut current = live.fork.lock().unwrap();
                        if current.as_ref().is_some_and(|current| current.same(&fork)) {
                            *current = None;
                        }
                        live.retiring.lock().unwrap().retain(|old| !old.same(&fork));
                        service.fork_gone(&live, &fork);
                    }
                    if matches!(
                        reply.finish,
                        ForkFinish::EndTurn
                            | ForkFinish::MaxTokens
                            | ForkFinish::ToolCallRefused
                            // The tool step cap was reached; the text so far is the answer.
                            | ForkFinish::StepLimit
                    ) && !reply.answer.is_empty()
                    {
                        result.answer = Some(reply.answer.clone());
                        result.output = reply.answer;
                    }
                    result.next_id = next_id;
                    if result.answer.is_some() {
                        tracing::info!(
                            call_id,
                            agent_id = agent,
                            ask_id = id,
                            elapsed_ms = started.elapsed().as_millis() as u64,
                            effort_applied,
                            tools,
                            finish,
                            "voice quick question answered"
                        );
                    } else {
                        tracing::warn!(
                            call_id,
                            agent_id = agent,
                            ask_id = id,
                            elapsed_ms = started.elapsed().as_millis() as u64,
                            effort_applied,
                            tools,
                            finish,
                            reason = "empty_answer",
                            "voice quick question ended without answer"
                        );
                    }
                    return result;
                }
                Ok(Err(error)) => {
                    reason = error_kind(&error).to_owned();
                    match refusal_code(&error) {
                        Some("fork_ended" | "unknown_fork" | "fork_base_unavailable") => {
                            recover = true;
                            break;
                        }
                        Some("fork_busy") if !sent && was_abandoned => {
                            recover = true;
                            break;
                        }
                        Some("fork_busy") if sent => {
                            if tokio::time::timeout_at(
                                deadline,
                                tokio::time::sleep(Duration::from_secs(1)),
                            )
                            .await
                            .is_err()
                            {
                                result.abandoned = true;
                                reason = "busy_exhausted".into();
                                break;
                            }
                        }
                        Some(_) => break,
                        None => {
                            attempts += 1;
                            sent = true;
                            if attempts >= 3 {
                                result.abandoned = true;
                                break;
                            }
                        }
                    }
                }
                Err(_) => {
                    reason = "timeout".into();
                    attempts += 1;
                    sent = true;
                    if attempts >= 3 || tokio::time::Instant::now() >= deadline {
                        result.abandoned = true;
                        break;
                    }
                }
            }
        }
        tracing::warn!(
            call_id,
            agent_id = agent,
            ask_id = id,
            elapsed_ms = started.elapsed().as_millis() as u64,
            tools,
            reason,
            "voice quick question ended without answer"
        );
        if !recover || recovered {
            break;
        }
        front::asked(&service, &live);
        let old = {
            let mut current = live.fork.lock().unwrap();
            if current.as_ref().is_some_and(|current| current.same(&fork)) {
                current.take()
            } else {
                None
            }
        };
        if let Some(old) = old {
            let service = service.clone();
            let live = live.clone();
            service.clone().spawn(async move {
                service.end_live_fork(&live, old).await;
            });
        }
        // The next iteration performs the one permitted prepare and consumes a new id.
    }
    result.next_id = next_id;
    if tokio::time::Instant::now() >= deadline {
        result.output = ASK_TIMED_OUT.into();
    }
    result
}
