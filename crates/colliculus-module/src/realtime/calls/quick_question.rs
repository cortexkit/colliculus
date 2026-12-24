//! The question a voice asks its agent's own head session during a call,
//! answered by a read-only fork of that session.

use super::front;
use cortexkit_role_llm_runner::fork_answer::{ForkAskRequest, ForkEffort};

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
pub(super) fn quick_question(fork: &front::Fork, id: &str, question: &str) -> ForkAskRequest {
    // Runners without the tools group refuse these members, so put the
    // framing inside the question when the runner cannot accept it separately.
    let tools = fork
        .head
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
        .head
        .description
        .declares(cortexkit_role_llm_runner::capabilities::FORK_EFFORT)
    {
        request.effort = Some(ForkEffort::Low);
    }
    request
}
