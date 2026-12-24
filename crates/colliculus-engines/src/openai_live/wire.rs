use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, OnceLock,
};

use async_trait::async_trait;
use cortexkit_role_media::realtime::SDP_MAX;
use futures_util::{
    stream::{SplitSink, SplitStream},
    SinkExt, StreamExt,
};
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{net::TcpStream, sync::Mutex};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{client::IntoClientRequest, http::HeaderName, Message},
    MaybeTlsStream, WebSocketStream,
};
use zeroize::Zeroizing;

use super::{
    AnswerSdp, Command, CreateError, CreateRequest, Created, JoinRequest, LiveConnection,
    LiveEvent, LiveSender, OpenaiLive, OpenaiLiveEngine, MODEL, SESSION_ID_MAX,
};
use crate::{
    engine::{http::bounded_bytes, ClassifiedOutcome as Outcome, EngineCredential, EngineFailure},
    openai::{common, error_outcome},
    tls,
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

// The answer SDP is the largest member of a create reply.
const MAX_REPLY_BYTES: usize = SDP_MAX + 64 * 1024;
// Reflected audio arrives about ten times a second; the reader skips it
// after reading only its type.
const REFLECTED_AUDIO: [&str; 2] = ["session.input_audio.append", "session.output_audio.delta"];

fn failure(outcome: Outcome) -> EngineFailure {
    common::failure(outcome, None, None, "Live session exchange failed")
}

fn base_url(base: &str) -> Result<Url, EngineFailure> {
    let url = Url::parse(base).map_err(|_| failure(Outcome::Refused))?;
    let loopback_test = cfg!(test) && url.scheme() == "http" && url.host_str() == Some("127.0.0.1");
    if !(url.scheme() == "https" || loopback_test)
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(failure(Outcome::Refused));
    }
    Ok(url)
}

/// `POST {base}/live/sessions`, the URL whose host the caller checks
/// against the key's allowed hosts before reading the key.
pub fn create_url(base: &str) -> Result<String, EngineFailure> {
    let mut url = base_url(base)?;
    url.path_segments_mut()
        .map_err(|_| failure(Outcome::Refused))?
        .pop_if_empty()
        .extend(["live", "sessions"]);
    Ok(url.into())
}

/// `wss://{base host and path}/live/sessions/{id}/attach`, derived from the
/// same catalog base as the create.
pub fn join_url(base: &str, session_id: &str) -> Result<String, EngineFailure> {
    if !valid_session_id(session_id) || matches!(session_id, "." | "..") {
        return Err(failure(Outcome::Refused));
    }
    let mut url = base_url(base)?;
    let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
    url.set_scheme(scheme)
        .map_err(|_| failure(Outcome::Refused))?;
    url.path_segments_mut()
        .map_err(|_| failure(Outcome::Refused))?
        .pop_if_empty()
        .extend(["live", "sessions", session_id, "attach"]);
    Ok(url.into())
}

fn valid_session_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= SESSION_ID_MAX
}

fn auth(credential: &EngineCredential) -> Result<reqwest::header::HeaderValue, EngineFailure> {
    common::auth_header(credential).map_err(|_| failure(Outcome::Refused))
}

/// The session body. `input` holds the earlier conversation as a single
/// developer message, which the vendor treats as trusted application text.
pub(super) fn session_body(request: &CreateRequest<'_>) -> Value {
    let input: Vec<Value> = if request.history.is_empty() {
        Vec::new()
    } else {
        vec![json!({
            "type": "message",
            "role": "developer",
            "content": [{"type": "input_text", "text": request.history}],
        })]
    };
    json!({
        "session": {
            "model": MODEL,
            "instructions": request.instructions,
            "input": input,
            "audio": {"output": {"voice": request.voice}},
            "speech_eagerness": "low",
            // No acknowledgement delay: the vendor's default applies.
            "delegation": {"type": "client"},
            "store": false,
        },
        "transport": {"type": "webrtc", "sdp": request.offer_sdp},
    })
}

#[derive(Deserialize)]
struct CreateReply {
    session: CreatedSession,
    transport: CreatedTransport,
}

#[derive(Deserialize)]
struct CreatedSession {
    id: String,
}

#[derive(Deserialize)]
struct CreatedTransport {
    sdp: String,
}

#[async_trait]
impl OpenaiLiveEngine for OpenaiLive {
    async fn create(&self, request: CreateRequest<'_>) -> Result<Created, CreateError> {
        let url = create_url(request.base_url).map_err(CreateError::Refused)?;
        let name =
            reqwest::header::HeaderName::from_bytes(request.credential.auth.header.as_bytes())
                .map_err(|_| CreateError::Refused(failure(Outcome::Refused)))?;
        let value = auth(request.credential).map_err(CreateError::Refused)?;
        let send = self
            .client
            .post(url)
            .header(name, value)
            .json(&session_body(&request))
            .timeout(self.timeout)
            .send();
        let response = send
            .await
            .map_err(|_| CreateError::Unknown(failure(Outcome::Unavailable)))?;
        let status = response.status();
        if !status.is_success() {
            let hint = response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .and_then(common::seconds_to_ms);
            let bytes = bounded_bytes(response, MAX_REPLY_BYTES)
                .await
                .unwrap_or_default();
            let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            let code = common::provider_code(body.pointer("/error/code"));
            // Names the refused field. OpenAI's message isn't logged, because it
            // can quote the request, which holds the person's context.
            tracing::warn!(
                status = status.as_u16(),
                code = code.as_deref().unwrap_or_default(),
                param = common::provider_code(body.pointer("/error/param")).unwrap_or_default(),
                "OpenAI refused to open a GPT-Live session"
            );
            let invalid_key = request.credential.invalid_key.matches(
                status.as_u16(),
                &body,
                status == StatusCode::UNAUTHORIZED,
            );
            let error = common::failure(
                if status == StatusCode::REQUEST_TIMEOUT {
                    Outcome::Unavailable
                } else {
                    error_outcome(status.as_u16(), code.as_deref(), invalid_key)
                },
                code,
                hint,
                "Live session create failed",
            );
            // A client error means OpenAI refused the request; anything else
            // may have created a session on its side.
            return Err(
                if status.is_client_error() && status != StatusCode::REQUEST_TIMEOUT {
                    CreateError::Refused(error)
                } else {
                    CreateError::Unknown(error)
                },
            );
        }
        let bytes = Zeroizing::new(
            bounded_bytes(response, MAX_REPLY_BYTES)
                .await
                .map_err(|outcome| CreateError::Unknown(failure(outcome)))?,
        );
        let reply: CreateReply = serde_json::from_slice(&bytes)
            .map_err(|_| CreateError::Unknown(failure(Outcome::MalformedReply)))?;
        if !valid_session_id(&reply.session.id)
            || reply.transport.sdp.is_empty()
            || reply.transport.sdp.len() > SDP_MAX
        {
            return Err(CreateError::Unknown(failure(Outcome::MalformedReply)));
        }
        Ok(Created {
            session_id: reply.session.id,
            answer_sdp: AnswerSdp::new(reply.transport.sdp),
        })
    }

    async fn join(
        &self,
        request: JoinRequest<'_>,
    ) -> Result<Box<dyn LiveConnection>, EngineFailure> {
        let mut handshake = join_url(request.base_url, request.session_id)?
            .into_client_request()
            .map_err(|_| failure(Outcome::Refused))?;
        let name = HeaderName::from_bytes(request.credential.auth.header.as_bytes())
            .map_err(|_| failure(Outcome::Refused))?;
        handshake
            .headers_mut()
            .insert(name, auth(request.credential)?);
        let connect =
            connect_async_tls_with_config(handshake, None, false, Some(tls::websocket_connector()));
        let (socket, _) = tokio::time::timeout(self.timeout, connect)
            .await
            .map_err(|_| failure(Outcome::Unavailable))?
            .map_err(|_| failure(Outcome::Unavailable))?;
        let (sink, stream) = socket.split();
        Ok(Box::new(Connection {
            stream,
            sender: Arc::new(Sender {
                sink: Mutex::new(sink),
                timeout: self.timeout,
            }),
            finished: false,
        }))
    }
}

struct Connection {
    stream: SplitStream<Socket>,
    sender: Arc<Sender>,
    finished: bool,
}

#[async_trait]
impl LiveConnection for Connection {
    fn sender(&self) -> Arc<dyn LiveSender> {
        self.sender.clone()
    }

    async fn next_event(&mut self) -> Option<LiveEvent> {
        while !self.finished {
            match self.stream.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Some(event) = read_event(text.as_bytes()) {
                        return Some(event);
                    }
                }
                // Tungstenite queues the automatic pong and flushes it while reading.
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
                Some(Ok(Message::Binary(_))) => {}
                Some(Ok(Message::Close(_)) | Err(_)) | None => self.finished = true,
            }
        }
        None
    }
}

#[derive(Deserialize)]
struct Kind<'a> {
    #[serde(rename = "type", borrow)]
    kind: &'a str,
}

/// Reads one event. Reflected audio and unreadable frames give `None`; the
/// type of reflected audio is read without decoding its payload.
pub(super) fn read_event(bytes: &[u8]) -> Option<LiveEvent> {
    let kind = serde_json::from_slice::<Kind<'_>>(bytes).ok()?.kind;
    if REFLECTED_AUDIO.contains(&kind) {
        return None;
    }
    let event: Value = serde_json::from_slice(bytes).ok()?;
    let kind = kind.to_owned();
    Some(if kind == "session.closed" {
        LiveEvent::Closed {
            reason: event
                .get("reason")
                .and_then(Value::as_str)
                .filter(|reason| reason.len() <= 64)
                .map(str::to_owned),
            usage: event
                .get("usage")
                .filter(|usage| usage.is_object())
                .map(super::LiveUsage::read),
        }
    } else {
        LiveEvent::Other { kind, event }
    })
}

/// A non-negative JSON number as a plain decimal string (`12`, `12.5`), or
/// `None` for anything else, including a number serde would print with an
/// exponent.
pub(super) fn decimal(value: &Value) -> Option<String> {
    let number = value.as_number()?;
    if let Some(whole) = number.as_u64() {
        return Some(whole.to_string());
    }
    let text = number.to_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, "0"));
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    (digits(whole) && digits(fraction)).then_some(text)
}

struct Sender {
    sink: Mutex<SplitSink<Socket, Message>>,
    timeout: std::time::Duration,
}

#[async_trait]
impl LiveSender for Sender {
    async fn send(&self, command: Command) -> Result<String, EngineFailure> {
        let event_id = next_event_id();
        let body = command_body(&command, &event_id);
        let write = async {
            self.sink
                .lock()
                .await
                .send(Message::text(body.to_string()))
                .await
                .map_err(|_| failure(Outcome::Unavailable))
        };
        tokio::time::timeout(self.timeout, write)
            .await
            .map_err(|_| failure(Outcome::Unavailable))??;
        Ok(event_id)
    }
}

/// The wire form of a command (`live-conv.md`, "Add context during the
/// conversation": each append takes plain-string `content` and a required
/// `delegation_id`, `null` for session-wide context).
pub(super) fn command_body(command: &Command, event_id: &str) -> Value {
    match command {
        Command::Close => json!({"event_id": event_id, "type": "session.close"}),
        Command::Thinking {
            delegation_id,
            content,
        } => json!({
            "event_id": event_id,
            "type": "session.thinking.append",
            "delegation_id": delegation_id,
            "content": content,
        }),
        Command::Commentary {
            delegation_id,
            content,
        } => json!({
            "event_id": event_id,
            "type": "session.commentary.append",
            "delegation_id": delegation_id,
            "content": content,
        }),
    }
}

/// Event ids must stay unique within a session across every join, including
/// a join after a restart, so each process run gets its own random prefix.
pub(super) fn next_event_id() -> String {
    static RUN: OnceLock<String> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let run = RUN.get_or_init(|| {
        let seed = format!(
            "{:?}/{}/{:p}",
            std::time::SystemTime::now(),
            std::process::id(),
            &NEXT
        );
        format!("{:x}", Sha256::digest(seed.as_bytes()))[..16].to_owned()
    });
    format!("ck_{run}_{}", NEXT.fetch_add(1, Ordering::Relaxed))
}
