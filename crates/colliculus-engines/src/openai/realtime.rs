//! Client-secret minting and server-side connections to phone calls.

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_role_media::{
    errors::{Failure, RefusalClass},
    realtime::RealtimePurpose,
};
use futures_util::{
    stream::{SplitSink, SplitStream},
    FutureExt, SinkExt, StreamExt,
};
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::Value;
use tokio::{
    net::TcpStream,
    sync::{watch, Mutex},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};
use zeroize::Zeroizing;

use crate::engine::{
    realtime::{
        AttachRequest, CallReport, CallSender, CallSession, CallUpdate, ClientEvent, ClientSecret,
        HangupRequest, MintRequest, Minted, RealtimeEngine, SessionConfig,
    },
    ClassifiedOutcome as Outcome, EngineFailure,
};

use super::{common, error_outcome, OpenAi};

mod state;
#[cfg(test)]
mod tests;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub const DICTATION_SESSION: &str = r#"{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}}"#;
pub const BINDING_UPDATE: &str = r#"{"type":"session.update","session":{"type":"realtime"}}"#;

// Realtime session output voices: https://platform.openai.com/docs/guides/realtime-conversations#voice-options
pub const CALL_VOICES: &[(&str, &str)] = &[
    ("alloy", "Alloy"),
    ("ash", "Ash"),
    ("ballad", "Ballad"),
    ("coral", "Coral"),
    ("echo", "Echo"),
    ("sage", "Sage"),
    ("shimmer", "Shimmer"),
    ("verse", "Verse"),
    ("marin", "Marin"),
    ("cedar", "Cedar"),
];

fn failure(outcome: Outcome, code: Option<String>) -> EngineFailure {
    common::failure(outcome, code, None, "realtime provider exchange failed")
}

fn mismatch(code: Option<String>) -> EngineFailure {
    let mut error = Failure::new(
        "vendor_call_mismatch".into(),
        RefusalClass::Permanent,
        "vendor call did not confirm the minted session".into(),
    );
    if let Some(code) = code {
        error.detail = Some([("provider_code".into(), code)].into());
    }
    EngineFailure::Passthrough(error)
}

fn base_url(base: &str) -> Result<Url, EngineFailure> {
    let url = Url::parse(base).map_err(|_| failure(Outcome::MalformedReply, None))?;
    if !matches!(url.scheme(), "https" | "http")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(failure(Outcome::MalformedReply, None));
    }
    Ok(url)
}

pub fn mint_url(base: &str) -> Result<String, EngineFailure> {
    let mut url = base_url(base)?;
    url.set_path(&format!(
        "{}/realtime/client_secrets",
        url.path().trim_end_matches('/')
    ));
    Ok(url.into())
}

pub fn attach_url(base: &str, call_id: &str) -> Result<String, EngineFailure> {
    if call_id.is_empty() {
        return Err(mismatch(None));
    }
    let mut url = base_url(base)?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|_| failure(Outcome::MalformedReply, None))?;
    url.set_path(&format!("{}/realtime", url.path().trim_end_matches('/')));
    url.query_pairs_mut().append_pair("call_id", call_id);
    Ok(url.into())
}

pub fn hangup_url(base: &str, call_id: &str) -> Result<String, EngineFailure> {
    if call_id.is_empty() || matches!(call_id, "." | "..") {
        return Err(failure(Outcome::Refused, None));
    }
    let mut url = base_url(base)?;
    url.path_segments_mut()
        .map_err(|_| failure(Outcome::MalformedReply, None))?
        .pop_if_empty()
        .extend(["realtime", "calls", call_id, "hangup"]);
    Ok(url.into())
}

#[derive(Deserialize)]
struct MintReply {
    value: ClientSecret,
    expires_at: u64,
    session: MintSession,
}

#[derive(Deserialize)]
struct MintSession {
    id: String,
}

#[async_trait]
impl RealtimeEngine for OpenAi {
    async fn mint(&self, request: MintRequest) -> Result<Minted, EngineFailure> {
        if !(10..=60).contains(&request.expires_after_s) {
            return Err(unsupported("expires_after_s"));
        }
        let mint = async {
            let session = session_body(request.session)?;
            let body = format!(
                r#"{{"session":{session},"expires_after":{{"anchor":"created_at","seconds":{}}}}}"#,
                request.expires_after_s
            );
            let mut response = self
                .client
                .post(mint_url(&request.base_url)?)
                .header("content-type", "application/json")
                .header(
                    &request.credential.auth.header,
                    common::auth_header(&request.credential)
                        .map_err(|_| failure(Outcome::Refused, None))?,
                )
                .body(body)
                .send()
                .await
                .map_err(|_| failure(Outcome::Unavailable, None))?;
            let status = response.status();
            let hint = response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .and_then(common::seconds_to_ms);
            // Do not put the successful reply into a generic JSON value: its secret
            // must be owned by a zeroizing wrapper, including while decoding fails.
            let mut bytes = Zeroizing::new(Vec::new());
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| failure(Outcome::Unavailable, None))?
            {
                bytes.extend_from_slice(&chunk);
            }
            if !status.is_success() {
                let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                let code = common::provider_code(body.pointer("/error/code"));
                let invalid_key = request.credential.invalid_key.matches(
                    status.as_u16(),
                    &body,
                    status.as_u16() == 401,
                );
                return Err(common::failure(
                    error_outcome(status.as_u16(), code.as_deref(), invalid_key),
                    code,
                    hint,
                    "client-secret provider exchange failed",
                ));
            }
            let reply: MintReply = serde_json::from_slice(&bytes)
                .map_err(|_| failure(Outcome::MalformedReply, None))?;
            if reply.value.expose().is_empty()
                || reply.session.id.is_empty()
                || reply.expires_at == 0
            {
                return Err(failure(Outcome::MalformedReply, None));
            }
            Ok(Minted {
                secret: reply.value,
                session_id: reply.session.id,
                expires_at: reply.expires_at,
            })
        };
        tokio::time::timeout(self.timeout, mint)
            .await
            .map_err(|_| failure(Outcome::Unavailable, None))?
    }

    async fn attach(&self, request: AttachRequest) -> Result<Box<dyn CallSession>, EngineFailure> {
        if request.expected_session_id.is_empty() {
            return Err(mismatch(None));
        }
        let mut handshake = attach_url(&request.base_url, &request.call_id)?
            .into_client_request()
            .map_err(|_| mismatch(None))?;
        let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(
            request.credential.auth.header.as_bytes(),
        )
        .map_err(|_| failure(Outcome::Refused, None))?;
        handshake.headers_mut().insert(
            name,
            common::auth_header(&request.credential)
                .map_err(|_| failure(Outcome::Refused, None))?,
        );
        let (mut socket, _) = connect_async(handshake).await.map_err(|_| mismatch(None))?;
        let binding = if request.purpose == RealtimePurpose::VoiceFront {
            serde_json::json!({"event_id": next_event_id(), "type": "session.update", "session": {"type": "realtime"}}).to_string()
        } else {
            BINDING_UPDATE.into()
        };
        socket
            .send(Message::text(binding))
            .await
            .map_err(|_| mismatch(None))?;
        // The caller's routing deadline, not vendor_timeout_s, bounds this attach.
        // Dropping this future at that deadline drops its owned connection too.
        let mut state = state::State::new(request.purpose);
        let mut updates = VecDeque::new();
        loop {
            let frame = match read_frame(&mut socket).await {
                Ok(Some(frame)) => frame,
                _ => return Err(mismatch(None)),
            };
            let code = match frame["type"].as_str() {
                Some("session.updated") => {
                    if frame.pointer("/session/id").and_then(Value::as_str)
                        == Some(request.expected_session_id.as_str())
                    {
                        let (sink, stream) = socket.split();
                        let (alive, closed) = watch::channel(());
                        return Ok(Box::new(Session {
                            socket: stream,
                            sender: Arc::new(Sender {
                                sink: Mutex::new(sink),
                                timeout: self.timeout,
                                closed,
                            }),
                            _alive: alive,
                            client: self.client.clone(),
                            timeout: self.timeout,
                            hangup_request: Some(HangupRequest {
                                base_url: request.base_url,
                                credential: request.credential,
                                call_id: request.call_id,
                            }),
                            hangup_result: None,
                            state,
                            updates,
                            finished: false,
                        }));
                    }
                    None
                }
                Some("error") => common::provider_code(frame.pointer("/error/code")),
                _ => {
                    // The phone can already be sending audio when we attach. Keep
                    // early usage in memory, exposing it only after binding succeeds.
                    state
                        .ingest(frame, &mut updates)
                        .map_err(|_| mismatch(None))?;
                    continue;
                }
            };
            // Queue a close if immediately writable, but never let a mismatched peer
            // delay refusal. Dropping the socket closes our connection in either case.
            let _ = socket.close(None).now_or_never();
            return Err(mismatch(code));
        }
    }

    async fn hangup(&self, request: HangupRequest) -> Result<(), EngineFailure> {
        hangup(&self.client, self.timeout, request).await
    }
}

fn session_body(config: SessionConfig) -> Result<String, EngineFailure> {
    match config {
        // This string is intentionally not round-tripped through a JSON map: the
        // already deployed dictation session keeps its exact wire representation.
        SessionConfig::Dictation => Ok(DICTATION_SESSION.into()),
        SessionConfig::VoiceFront(config) => {
            let tools: Vec<_> = config
                .tools
                .into_iter()
                .map(|tool| {
                    serde_json::json!({
                        "type": "function", "name": tool.name, "description": tool.description,
                        "parameters": tool.parameters,
                    })
                })
                .collect();
            serde_json::to_string(&serde_json::json!({
                "type": "realtime", "model": config.model,
                "audio": {
                    // A handset held at the ear. Semantic turn detection at low
                    // eagerness lets the person pause mid-thought without being
                    // cut off; the default interrupt_response stays on, so the
                    // person can still talk over the voice.
                    "input": {"transcription": {"model": config.transcription_model},
                              "noise_reduction": {"type": "near_field"},
                              "turn_detection": {"type": "semantic_vad", "eagerness": "low"}},
                    "output": {"voice": config.voice},
                },
                "instructions": config.instructions, "tools": tools, "tool_choice": "auto",
            }))
            .map_err(|_| failure(Outcome::MalformedReply, None))
        }
    }
}

fn unsupported(field: &str) -> EngineFailure {
    let mut error = Failure::new(
        "unsupported".into(),
        RefusalClass::Permanent,
        "realtime session option is not served".into(),
    );
    error.detail = Some([("field".into(), field.into())].into());
    EngineFailure::Passthrough(error)
}

async fn hangup(
    client: &Client,
    timeout: Duration,
    request: HangupRequest,
) -> Result<(), EngineFailure> {
    let attempt = async {
        let response = client
            .post(hangup_url(&request.base_url, &request.call_id)?)
            .header(
                &request.credential.auth.header,
                common::auth_header(&request.credential)
                    .map_err(|_| failure(Outcome::Refused, None))?,
            )
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable, None))?;
        // When the phone hangs up first, OpenAI has already closed the call and
        // answers 404 (seen live, 17 Nov 2026). That is the normal end of a call,
        // so it is logged at info; any other non-2xx stays a warning.
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            tracing::info!(
                call_id = request.call_id,
                status = status.as_u16(),
                "vendor hangup found the call already ended"
            );
        } else if !status.is_success() {
            tracing::warn!(
                call_id = request.call_id,
                status = status.as_u16(),
                "vendor hangup answered non-2xx"
            );
        }
        // The vendor documents neither a success body nor an already-ended reply.
        // Consume the exchange without using its answer to decide cleanup success.
        let _ = response
            .bytes()
            .await
            .map_err(|_| failure(Outcome::Unavailable, None))?;
        Ok(())
    };
    tokio::time::timeout(timeout, attempt)
        .await
        .map_err(|_| failure(Outcome::Unavailable, None))?
}

async fn read_frame(socket: &mut Socket) -> Result<Option<Value>, EngineFailure> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return common::exact_json(text.as_bytes())
                    .map(Some)
                    .map_err(|_| failure(Outcome::MalformedReply, None));
            }
            Some(Ok(Message::Close(_))) | None => return Ok(None),
            Some(Err(_)) => return Err(failure(Outcome::Unavailable, None)),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => socket
                .flush()
                .await
                .map_err(|_| failure(Outcome::Unavailable, None))?,
            _ => return Err(failure(Outcome::MalformedReply, None)),
        }
    }
}

struct Session {
    socket: SplitStream<Socket>,
    sender: Arc<Sender>,
    // When the receiving session is dropped, every sender clone is cancelled.
    _alive: watch::Sender<()>,
    client: Client,
    timeout: Duration,
    hangup_request: Option<HangupRequest>,
    hangup_result: Option<Result<(), EngineFailure>>,
    state: state::State,
    updates: VecDeque<CallUpdate>,
    finished: bool,
}

#[async_trait]
impl CallSession for Session {
    fn sender(&self) -> Arc<dyn CallSender> {
        self.sender.clone()
    }

    async fn next_update(&mut self) -> Option<CallUpdate> {
        if self.finished {
            return None;
        }
        loop {
            if let Some(update) = self.updates.pop_front() {
                return Some(update);
            }
            let result = match read_update_frame(&mut self.socket).await {
                Ok(Some(frame)) => self.state.ingest(frame, &mut self.updates),
                Ok(None) => {
                    self.finished = true;
                    return Some(CallUpdate::Finished(None));
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                self.state.failure = Some(error.clone());
                self.finished = true;
                return Some(CallUpdate::Finished(Some(error)));
            }
        }
    }

    fn report(&self) -> CallReport {
        self.state.report()
    }

    async fn hangup(&mut self) -> Result<(), EngineFailure> {
        if let Some(request) = self.hangup_request.take() {
            self.hangup_result = Some(hangup(&self.client, self.timeout, request).await);
        }
        self.hangup_result.clone().unwrap_or(Ok(()))
    }
}

struct Sender {
    sink: Mutex<SplitSink<Socket, Message>>,
    timeout: Duration,
    closed: watch::Receiver<()>,
}

#[async_trait]
impl CallSender for Sender {
    async fn send(&self, event: ClientEvent) -> Result<String, EngineFailure> {
        let event_id = next_event_id();
        let body = match event {
            ClientEvent::FunctionOutput { call_id, output } => serde_json::json!({
                "event_id": event_id, "type": "conversation.item.create",
                "item": {"type": "function_call_output", "call_id": call_id, "output": output},
            }),
            ClientEvent::ResponseCreate => serde_json::json!({
                "event_id": event_id, "type": "response.create",
            }),
            ClientEvent::FinalSpeech { text } => serde_json::json!({
                "event_id": event_id, "type": "response.create",
                "response": {"conversation": "none", "input": [], "output_modalities": ["audio"],
                    "tool_choice": "none", "metadata": {"colliculus": "final_speech"},
                    "instructions": format!("Say exactly this sentence and nothing else: {text}")},
            }),
            ClientEvent::SessionUpdate { instructions } => serde_json::json!({
                "event_id": event_id, "type": "session.update",
                "session": {"type": "realtime", "instructions": instructions},
            }),
            // System messages accept only input_text content.
            ClientEvent::SystemMessage { text } => serde_json::json!({
                "event_id": event_id, "type": "conversation.item.create",
                "item": {"type": "message", "role": "system",
                         "content": [{"type": "input_text", "text": text}]},
            }),
        };
        let mut closed = self.closed.clone();
        let write = async {
            self.sink
                .lock()
                .await
                .send(Message::text(body.to_string()))
                .await
                .map_err(|_| failure(Outcome::Unavailable, None))
        };
        tokio::select! {
            biased;
            _ = closed.changed() => Err(failure(Outcome::Unavailable, None)),
            result = tokio::time::timeout(self.timeout, write) => {
                result.map_err(|_| failure(Outcome::Unavailable, None))??;
                Ok(event_id)
            }
        }
    }
}

fn next_event_id() -> String {
    static NEXT_EVENT: AtomicU64 = AtomicU64::new(1);
    format!("ck_{}", NEXT_EVENT.fetch_add(1, Ordering::Relaxed))
}

async fn read_update_frame(
    socket: &mut SplitStream<Socket>,
) -> Result<Option<Value>, EngineFailure> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return common::exact_json(text.as_bytes())
                    .map(Some)
                    .map_err(|_| failure(Outcome::MalformedReply, None))
            }
            Some(Ok(Message::Close(_))) | None => return Ok(None),
            Some(Err(_)) => return Err(failure(Outcome::Unavailable, None)),
            // Tungstenite queues the automatic pong and flushes it while reading.
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            _ => return Err(failure(Outcome::MalformedReply, None)),
        }
    }
}
