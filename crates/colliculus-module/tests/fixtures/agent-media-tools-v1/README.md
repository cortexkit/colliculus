# Agent media tool exchanges (`agent-media-tools-v1`)

Samples for CKDESK and CKIOS. `exchanges.json` captures tool response bodies
and the matching requests sent to prefrontal (which owns wake delivery):

- `waiting`: the instant `generate_image` reply, `media_task` status, and
  `awaited_work.open` request share a task key and approval card id.
- `succeeded`: the same task after approval; the finish summary names the two
  artifact ids listed by `media_task`.
- `failed`: a different task after the person declines; the finish summary
  uses the code and message from `media_task`.
- `local`: the `media_task` status of an accepted local task. Both cost fields
  are absent, not `null` or zero.

The drift test calls the real tool-provider handler, runs jobs through its
SQLite-backed queue, and records the outgoing awaited-work requests. Routing,
spending, vendor output and artifact storage are fixtures; no network or
credentials are used. Only the random task ids and module instance id are
replaced with stable examples. To regenerate from the repository root:

```sh
COLLICULUS_REGENERATE_AGENT_MEDIA_TOOL_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --lib service::handler::media_tool_tests::agent_media_tools_v1_samples_replay_handler_and_peer_requests -- --exact
```
