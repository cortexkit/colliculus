# Desktop voice-message exchanges

Set: `desktop-voice-message-v1.1`.

Each JSON file is one generated management exchange. `request` is the body the
desktop app sends, with the contract's qualified `method` and its `params`.
`frame` names the reply frame and `answer` is its body exactly as on the wire:
a `response` carries `{"result": <answer>}`, and an `error` carries the
refusal `{code, message, detail}` with no envelope. There is no extra JSON-RPC
wrapper. All ids are invented; there are no provider credentials or
authorization tokens.

The Alfonso desktop app calls Colliculus on the same computer, not through
Connected Devices. The route has principal `direct`, and the daemon marks it
as opened by `alfonso-desktop` using `route.bind`'s `operator_app` (`app` and
`pid`). This mark admits `context.for_agent` under
`operator_app:alfonso-desktop` in the default reader list. Uploads and jobs
still use `direct`; there is no federated scope or usage device.

Uploads are WAV. The two append files are **alternative forms**, not consecutive
appends: both start at offset zero and carry the same 52-byte WAV. For the
framed form, encode `request.head` as the framed-calls-v1 JSON head and
base64-decode `request.payload_b64` into the raw payload. `head.params` has no
`data` member. For JSON append, send `params.data` as base64 normally.

Send `requirements.input_bytes` to `route.select` with the decoded WAV byte
count (not the length of the base64 text), so routing skips engines whose
input limits are too small. The routing exchange itself, including `no_route`
and its `missing_capability` reason, belongs to routing and is not in this set.

The tiny WAV demonstrates binary transport and its SHA-256, not intelligible
speech. Transcript content comes from a scripted engine. All frame bodies come
from the real handler, with real storage, context building and the attempt
runner; only generated upload and job ids become fixed invented placeholders.
The real pack builder computes the context version with the fixture clock. No
vendor is contacted.

## Exchanges

- `upload_begin`: open a WAV upload; `upload_append_json` and
  `upload_append_framed`: append its bytes in either supported form;
  `upload_status`: inspect the open upload; `upload_commit`: commit it.
- `context_full`: the agent's real bias pack, built from invented fleet names.
  Its `privacy` names all six kinds of media, those without a setting included.
  `context_refused_plain_direct`: the identical request without the desktop
  app mark gets a refusal, although the route principal is still `direct`.
- `submit_accepted`: submit the committed audio with the stated `agent_id` and
  `input.bias.terms` copied from `context_full.terms` as-is: the same
  `{text, weight}` terms in pack order. Colliculus trims the list per engine and
  reports `bias_applied` in the result. Bias is forwarded remotely only when the
  pack's `privacy.transcribe.bias_remote` is true. Send `input.language` only
  when the person chose a language; this request deliberately omits it.
- `status_queued`, `status_running`, `status_done`: snapshots of that biased
  job, held before dispatch, paused inside the engine, then completed.
  `result_job_not_done`: a result read while it is still queued.
- `result_done_bias`: that same job's result, with bias accounting computed by
  the real attempt path. The fake remote engine accepts one phrase, so some
  terms are used and some dropped. The test checks the terms forwarded to the
  engine.
- `status_failed`: a separate job whose fake engine reports a permanent empty
  transcript failure. `result_no_speech`: a different job that succeeds with
  `no_speech: true` and empty `text` and `words`; this is not a failure.
- `submit_missing_decision`: omit the required routing decision;
  `submit_routing_refused`: the fake router refuses an unknown decision;
  `submit_input_too_large`: a real committed 53-byte object exceeds the fixture
  engine's 52-byte limit. Production limits come from the selected engine.
- `submit_privacy_local_only`: the person set voice messages to "Keep on my
  devices", and the chosen engine runs at a provider. Nothing was sent.

## Regeneration and drift checks

`crates/colliculus-module/tests/samples/desktop_voice_message.rs` uses the same
in-process conformance harness and scripted engine as the phone samples. Every
exchange is regenerated independently of the committed JSON. The drift test
compares complete canonical file bytes, names the differing file, checks the
exact inventory, and verifies sorted `SHA256SUMS` entries for every file except
`SHA256SUMS` itself (including this README). Regeneration requires explicit
opt-in from the repository root:

```sh
COLLICULUS_REGENERATE_DESKTOP_VOICE_MESSAGE_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --test samples voice_message::desktop_voice_message::desktop_voice_message_samples_replay_served_handler_bytes -- --exact
```

`samples.rs` also checks the exchange tags and frame shapes and round-trips
request params and answers through `cortexkit-role-media` types. The framed
append uses a strict `{upload_id, offset}` params type and decodes the base64
payload to check that it carries the same WAV as the JSON append.
