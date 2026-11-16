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
use colliculus_engines::engine::realtime::{CallSender, ClientEvent, FunctionCall, VendorError};
use cortexkit_role_llm_runner::fork_answer::{ForkAskRequest, ForkFinish};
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
    Context {
        version: String,
        instructions: String,
    },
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
    installed: String,
    context_pending: VecDeque<(String, String, String)>,
    context_at: u64,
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
    pub pack: Option<Task<Result<(String, String), Refusal>>>,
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
            installed: fork.map(|f| f.version.clone()).unwrap_or_default(),
            context_pending: VecDeque::new(),
            context_at: now.saturating_add(120_000),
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
            pack: None,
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
        if self.pack.is_none() {
            let dirty = live
                .context_dirty
                .swap(false, std::sync::atomic::Ordering::AcqRel);
            if dirty || service.now() >= self.context_at {
                self.context_at = service.now().saturating_add(120_000);
                let service = service.clone();
                let principal = record.usage.principal.clone();
                let model = record.usage.model.clone();
                let agent = self.agent.clone();
                let call_id = record.usage.call_id.clone().unwrap();
                self.pack = Some(Box::pin(async move {
                    tracing::info!(
                        call_id,
                        agent_id = agent,
                        trigger = if dirty { "wake" } else { "timer" },
                        "voice context refresh started"
                    );
                    let result = tokio::time::timeout(
                        service.timeout(),
                        service.front_pack(&principal, &agent, &model),
                    )
                    .await;
                    match result {
                        Ok(Ok((version, session))) => Ok((version, session.instructions)),
                        Ok(Err(error)) => {
                            tracing::warn!(
                                call_id,
                                agent_id = agent,
                                reason = error.code,
                                "voice context refresh failed"
                            );
                            Err(error)
                        }
                        Err(_) => {
                            tracing::warn!(
                                call_id,
                                agent_id = agent,
                                reason = "timeout",
                                "voice context refresh failed"
                            );
                            Err(unavailable())
                        }
                    }
                }));
            }
        }
        if self.write.is_none() {
            self.continue_response();
            if let Some(write) = self.queue.pop_front() {
                let event = match &write {
                    Write::Output { call, output } => ClientEvent::FunctionOutput {
                        call_id: call.clone(),
                        output: output.clone(),
                    },
                    Write::Create { .. } => ClientEvent::ResponseCreate,
                    Write::Context { instructions, .. } => ClientEvent::SessionUpdate {
                        instructions: instructions.clone(),
                    },
                };
                let timeout = service.timeout();
                let call_id = record.usage.call_id.clone().unwrap();
                let agent_id = self.agent.clone();
                self.write = Some(Box::pin(async move {
                    let started = tokio::time::Instant::now();
                    let result = tokio::time::timeout(timeout, sender.send(event)).await;
                    if let Write::Context { version, .. } = &write {
                        match &result {
                            Ok(Ok(_)) => tracing::info!(
                                call_id,
                                agent_id,
                                pack_version = version,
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
        }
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
            Write::Context {
                version,
                instructions,
            } => {
                self.context_pending
                    .push_back((id.clone(), version.clone(), instructions.clone()))
            }
            Write::Create { .. } => {}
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
        live.closing
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.ask = None;
        self.write = None;
        self.pack = None;
        self.following = None;
        self.handoffs.close();
    }

    pub fn rebuilt(&mut self, result: Result<(String, String), Refusal>) {
        self.pack = None;
        if let Ok((version, instructions)) = result {
            if version != self.installed {
                self.queue.push_back(Write::Context {
                    version,
                    instructions,
                });
            }
        }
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
            CallUpdate::VendorError(error) => return self.error(error),
            _ if self.sender.is_none() => return true,
            CallUpdate::FunctionCall(call) => self.dispatch(call, live, call_id, now),
            CallUpdate::ResponseCreated { response_id } => {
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
            CallUpdate::SessionUpdated { instructions } => {
                if let Some(index) = self
                    .context_pending
                    .iter()
                    .position(|(_, _, text)| text == instructions)
                {
                    self.installed = self.context_pending[index].1.clone();
                    self.context_pending.drain(..=index);
                } else {
                    tracing::warn!("unmatched realtime session update");
                }
            }
            _ => {}
        }
        true
    }

    fn dispatch(&mut self, call: &FunctionCall, live: &Live, call_id: &str, now: u64) {
        if !self.seen.insert(call.call_id.clone()) {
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
        struct HandOff {
            urgent: bool,
        }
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
                .map(|a| {
                    self.transcript.handoff(&call.call_id);
                    self.handoffs
                        .dispatch(call.call_id.clone(), a.urgent, &self.transcript);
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

    fn error(&mut self, error: &VendorError) -> bool {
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
                Write::Context { .. } => {
                    self.context_pending.retain(|(pending, _, _)| pending != id);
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
        tracing::info!(
            call_id,
            agent_id = agent,
            ask_id = id,
            fork_id = fork.id,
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
                fork.runner
                    .fork_ask(ForkAskRequest::new(&fork.id, &id, &question)),
            )
            .await;
            match reply {
                Ok(Ok(reply)) => {
                    if reply.finish == ForkFinish::ToolCallRefused {
                        let mut current = live.fork.lock().unwrap();
                        if current.as_ref().is_some_and(|current| current.same(&fork)) {
                            *current = None;
                        }
                        live.retiring.lock().unwrap().retain(|old| !old.same(&fork));
                        service.fork_gone(&live, &fork);
                    }
                    if matches!(
                        reply.finish,
                        ForkFinish::EndTurn | ForkFinish::MaxTokens | ForkFinish::ToolCallRefused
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
                            "voice quick question answered"
                        );
                    } else {
                        tracing::warn!(
                            call_id,
                            agent_id = agent,
                            ask_id = id,
                            elapsed_ms = started.elapsed().as_millis() as u64,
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
    result
}
