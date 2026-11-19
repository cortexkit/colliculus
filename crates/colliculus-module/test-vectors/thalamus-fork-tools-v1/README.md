# fork-tools-v1

Reader samples for `fork_tools`, the opt-in quick-question tool group in §9.20
of the llm-runner contract. Each file names its host and contains three wire
bodies captured with that host's `fork_tools` setting enabled:

- `role.describe`: the reply body, including the capability and the provider
  framing map. `implementation_version` is written as `<v>`.
- `session.fork_ask`: the request parameters and the `reply` body. The eighth
  model reply contains a tool call, so the fork answers with `finish: "step_limit"`,
  text from before the call, and usage for eight requests.
- `tool.call`: the fixture provider's name and the `request` body it received
  for the first allowed call of that same ask. It has the request's `fork_id`,
  a unique `call_key`, and the frozen `schema_pin`. The eighth call is not dispatched.

The bodies come from the real-host tests in `runner/fork/`: OpenCode 2.3.2
(`real_opencode2_fork_tools_eighth_request_is_final`), Pi 1.5.2
(`real_pi_fork_tools_eighth_reply_stops_without_an_unanswered_call_in_the_branch`),
and Claude Code 2.1.327
(`real_claude_code_fork_tools_places_eighth_instruction_with_results`). These tests
use loopback model and tool-provider stand-ins, fixture prompts and no personal
data. The generated fork ID and call key are replaced with fixed IDs of the same
shape, keeping the fork ID identical across the two bodies.

`SHA256SUMS` pins the three JSON files. These are published samples: publish a
new set beside this one instead of changing them in place.
