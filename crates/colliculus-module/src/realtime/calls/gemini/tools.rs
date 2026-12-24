use super::{super::*, handoff, replies, GeminiLive};
use colliculus_engines::gemini_live::LiveModel;
use cortexkit_role_llm_runner::fork_answer::ForkFinish;
use serde::Deserialize;
use serde_json::Value;
use std::future::Future;
use tokio::time::Instant;

const ASK_FAILED: &str = "Lookup failed. Offer to look into it properly instead.";

/// Google puts this in front of a tool's name when a call came from its
/// background reasoning (seen on 2026-12-24). It names the same tool.
const THINKER_PREFIX: &str = "thinker:";

type ResultSender = watch::Sender<Option<ToolCallAnswer>>;
type ResultReceiver = watch::Receiver<Option<ToolCallAnswer>>;

#[derive(Default)]
pub(super) struct ToolCalls(HashMap<String, ToolCall>);

struct ToolCall {
    name: WatchTool,
    arguments: Value,
    result: ResultSender,
}

impl ToolCalls {
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }
}

enum Tool {
    Ask(String),
    HandOff,
    CheckReplies,
    Wait,
    Invalid,
}

impl Tool {
    fn parse(model: LiveModel, request: &ToolCallRequest) -> Self {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Ask {
            question: String,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Empty {}

        if request.validate().is_err() {
            return Self::Invalid;
        }
        match request.name {
            WatchTool::Ask => serde_json::from_value::<Ask>(request.arguments.clone())
                .ok()
                .filter(|ask| !ask.question.is_empty())
                .map_or(Self::Invalid, |ask| Self::Ask(ask.question)),
            WatchTool::HandOff
                if serde_json::from_value::<Empty>(request.arguments.clone()).is_ok() =>
            {
                Self::HandOff
            }
            _ if model == LiveModel::Duplex1
                && request.name.as_str() == replies::CHECK_REPLIES
                && serde_json::from_value::<Empty>(request.arguments.clone()).is_ok() =>
            {
                Self::CheckReplies
            }
            _ if request.name.as_str() == "wait_for_user"
                && serde_json::from_value::<Empty>(request.arguments.clone()).is_ok() =>
            {
                Self::Wait
            }
            _ => Self::Invalid,
        }
    }

    fn watch_name(&self) -> Option<WatchTool> {
        match self {
            Self::Ask(_) => Some(WatchTool::Ask),
            Self::HandOff => Some(WatchTool::HandOff),
            Self::CheckReplies | Self::Wait | Self::Invalid => None,
        }
    }
}

impl Calls {
    pub(crate) async fn gemini_tool_call(
        self: &Arc<Self>,
        principal: &str,
        mut request: ToolCallRequest,
    ) -> Result<ToolCallAnswer, Refusal> {
        let received = Instant::now();
        if let Some(name) = request.name.as_str().strip_prefix(THINKER_PREFIX) {
            request.name = WatchTool::new(name);
        }
        let result = {
            // Share the commit lock so a late call cannot reserve a tool or emit an event.
            let attached = self.gemini_live.lock().unwrap();
            let record = self.attached_gemini_relay(principal, &request.call_id)?;
            if record.terminal {
                return Ok(ended());
            }
            let live = attached.get(&record.usage.record_id).ok_or_else(storage)?;
            self.gemini_reserve_tool(live, record.usage.record_id, request, received)?
        };
        let mut result = result;
        let answer = result
            .wait_for(Option::is_some)
            .await
            .map_err(|_| unavailable())?;
        Ok(answer.as_ref().expect("waited for an answer").clone())
    }

    fn gemini_reserve_tool(
        self: &Arc<Self>,
        live: &Arc<GeminiLive>,
        record_id: String,
        request: ToolCallRequest,
        received: Instant,
    ) -> Result<ResultReceiver, Refusal> {
        let mut tools = live.tools.lock().unwrap();
        if let Some(first) = tools.0.get(&request.tool_call_id) {
            if first.name != request.name || first.arguments != request.arguments {
                return Err(super::super::super::audio::invalid("tool_call_id"));
            }
            return Ok(first.result.subscribe());
        }
        if !(1..=256).contains(&request.tool_call_id.len()) {
            return Err(super::super::super::audio::invalid("tool_call_id"));
        }
        let tool = Tool::parse(live.model, &request);
        let deadline =
            received + Duration::from_millis(15_000_u64.saturating_sub(request.elapsed_ms));
        let (result, receive) = watch::channel(None);
        let number = tools.0.len();
        tools.0.insert(
            request.tool_call_id,
            ToolCall {
                name: request.name,
                arguments: request.arguments,
                result: result.clone(),
            },
        );
        if let Some(name) = tool.watch_name() {
            // The phone sees one event for a recognized call even if no time remains to run it.
            let _ = live.events.send(
                WatchEvent::new(WatchType::ToolCall, request.call_id, self.now()).with_tool(name),
            );
        }
        if matches!(tool, Tool::CheckReplies) {
            // Answered here because the caller still holds the commit lock: no
            // message can arrive and the call can't end between giving out the
            // held messages and keeping the result for a repeat.
            result.send_replace(Some(self.check_gemini_replies(&record_id, deadline)));
            return Ok(receive);
        }
        let live = live.clone();
        let service = self.clone();
        // The worker, not the first RPC, owns the result and its deadline.
        self.spawn(async move {
            let answer = match tool {
                Tool::Wait => ToolCallAnswer::new(String::new(), false),
                Tool::Invalid => ToolCallAnswer::new("could not do that".into(), true),
                Tool::CheckReplies => unreachable!("answered before the worker starts"),
                Tool::Ask(question) => {
                    let id = format!("{record_id}/{number}");
                    run(
                        &live,
                        deadline,
                        ASK_TIMEOUT_RESULT,
                        ask(&live.fork, &id, &question),
                    )
                    .await
                }
                Tool::HandOff => {
                    return handoff::run(service, live, record_id, deadline, result).await
                }
            };
            result.send_replace(Some(answer));
        });
        Ok(receive)
    }
}

pub(super) fn ended() -> ToolCallAnswer {
    ToolCallAnswer::new("Call ended.".into(), true)
}

async fn run(
    live: &GeminiLive,
    deadline: Instant,
    timeout: &str,
    work: impl Future<Output = ToolCallAnswer>,
) -> ToolCallAnswer {
    tokio::select! {
        biased;
        _ = tokio::time::sleep_until(deadline) => ToolCallAnswer::new(timeout.into(), true),
        _ = live.stopped() => {
            if Instant::now() >= deadline { ToolCallAnswer::new(timeout.into(), true) } else { ended() }
        },
        answer = work, if Instant::now() < deadline => {
            if Instant::now() < deadline { answer } else { ToolCallAnswer::new(timeout.into(), true) }
        }
    }
}

async fn ask(fork: &front::Fork, id: &str, question: &str) -> ToolCallAnswer {
    let (request, _) = runtime::quick_question(fork, id, question);
    let reply = loop {
        match fork.runner.fork_ask(request.clone()).await {
            Err(error) if runtime::refusal_code(&error) == Some("fork_busy") => {
                // The outer deadline also bounds the sleep and every re-poll.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            reply => break reply,
        }
    };
    if let Ok(mut reply) = reply {
        if matches!(
            reply.finish,
            ForkFinish::EndTurn
                | ForkFinish::MaxTokens
                | ForkFinish::ToolCallRefused
                | ForkFinish::StepLimit
        ) && !reply.answer.trim().is_empty()
        {
            reply
                .answer
                .truncate(reply.answer.floor_char_boundary(16_384));
            return ToolCallAnswer::new(reply.answer, false);
        }
    }
    ToolCallAnswer::new(ASK_FAILED.into(), true)
}
