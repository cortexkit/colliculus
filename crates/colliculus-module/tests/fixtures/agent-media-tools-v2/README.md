# Agent media tool exchanges (`agent-media-tools-v2`)

Samples for the desktop (CKDESK) and iOS (CKIOS) apps. `exchanges.json`
captures replies from the `media` tool and matching requests sent to
prefrontal (which owns wake delivery):

- `waiting`: the instant reply to `action: "generate"`, `kind: "image"`, the
  `action: "status"` reply, and the `awaited_work.open` request share a task key
  and approval card id.
- `succeeded`: the same task after approval; the finish summary names the two
  artifact ids listed by `action: "status"`.
- `failed`: a different task after the person declines; the finish summary
  uses the code and message from `action: "status"`.
- `local`: the `action: "status"` reply for an accepted local task. Both cost
  fields are absent, not `null` or zero.

The drift test calls the real tool-provider handler, runs jobs through its
SQLite-backed queue, and records the outgoing awaited-work requests. Routing,
spending, vendor output and artifact storage are fixtures; no network or
credentials are used. Only the random task ids and module instance id are
replaced with stable examples. To regenerate from the repository root:

```sh
COLLICULUS_REGENERATE_AGENT_MEDIA_TOOL_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --lib service::handler::media_tool_tests::agent_media_tools_v2_samples_replay_handler_and_peer_requests -- --exact
(cd crates/colliculus-module/tests/fixtures/agent-media-tools-v2 && shasum -a 256 exchanges.json > SHA256SUMS)
```
