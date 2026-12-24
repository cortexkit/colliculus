# Phone voice-message exchanges

Set: `phone-voice-message-v3.1`.

Each JSON file is one generated management exchange. `request` is the
Callosum body, with the contract's qualified `method` and its `params`.
`frame` names the reply frame and `answer` is its body exactly as on the wire:
a `response` carries `{"result": <answer>}`, and an `error` carries the
refusal `{code, message, detail}` with no envelope. There is no extra JSON-RPC
wrapper. All ids are invented; there are no provider credentials or
authorization tokens.

The two append files are **alternative forms**, not consecutive appends:
both start at offset zero and carry the same 52-byte WAV. For the framed form,
encode `request.head` as the framed-calls-v1 JSON head and base64-decode
`request.payload_b64` into the raw payload. `head.params` has no `data` member.
For JSON append, send `params.data` as base64 normally.

The tiny WAV demonstrates binary transport and its SHA-256, not intelligible
speech. Transcript content comes from a scripted engine, not those four PCM
samples. All frame bodies come from the real handler, with real storage,
context building and the attempt runner; only generated upload and job ids
(including the job-derived usage record id) become fixed invented placeholders.
The real pack builder computes the context version with the fixture clock.
No vendor is contacted.

## Exchanges

- `upload_begin`: open a WAV upload; `upload_append_json` and
  `upload_append_framed`: append its bytes in either supported form;
  `upload_status`: inspect the open upload; `upload_commit`: commit it.
- `context_full`: the agent's real bias pack, built from invented fleet names.
  Its `privacy` names all six kinds of media, those without a setting included;
  `context_unchanged`: request the same pack with its `if_version`.
- `submit_accepted`: submit the committed audio with `input.bias.terms` copied
  from `context_full.terms` as-is: the same `{text, weight}` terms in pack order.
  Colliculus trims the list per engine and reports `bias_applied` in the result.
  Bias is forwarded remotely only when the pack's
  `privacy.transcribe.bias_remote` is true. Send `input.language` only when
  the person chose a language; this request deliberately omits it.
- `submit_ok_agent`: the same WAV and name list, with the phone app's stated
  `agent_id` and the accepted job id. `usage_read_with_caller`: usage for that
  job only, with the stated agent and the paired phone the daemon identified on
  the relayed connection. The principal is still `reserved:callosum`. The fixture
  sets a known feed ID in its test store so the usage reply is reproducible.
- `status_queued`, `status_running`, `status_done`: snapshots of that biased
  job, held before dispatch, paused inside the engine, then completed.
  `result_job_not_done`: a result read while it is still queued.
- `result_done_bias`: that same job's result, with bias accounting computed by
  the real attempt path. The fake remote engine accepts one phrase, so some
  terms are used and some dropped. The test also checks the terms actually
  forwarded to the engine. `result_done`: a separate job without bias; its
  detected output language does not imply a caller-selected input language.
- `status_failed`: a separate job whose fake engine reports a permanent empty
  transcript failure.
- `submit_missing_decision`: omit the required routing decision;
  `submit_routing_refused`: the fake router refuses an unknown decision;
  `submit_input_too_large`: a real committed 53-byte object exceeds the fixture
  engine's 52-byte limit. Production limits come from the selected engine.
- `submit_privacy_local_only`: the person set voice messages to "Keep on my
  devices", and the chosen engine runs at a provider. Nothing was sent.

## Regeneration and drift checks

`crates/colliculus-module/tests/samples/voice_message.rs` uses the same in-process
conformance harness and scripted engine as the other peer samples. Every
exchange is regenerated independently of the committed JSON. The drift test
compares complete canonical file bytes, names the differing file, checks the
exact inventory, and verifies sorted `SHA256SUMS` entries for every file except
`SHA256SUMS` itself (including this README). Regeneration requires explicit
opt-in from the repository root:

```sh
COLLICULUS_REGENERATE_VOICE_MESSAGE_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --test samples voice_message::phone_voice_message_samples_replay_served_handler_bytes -- --exact
```

`samples.rs` also reads every JSON file, checks the required exchange tags, checks
each answer's frame shape, and round-trips request params and answers through
`cortexkit-role-media` types.
The framed append instead uses a strict `{upload_id, offset}` params type and
decodes its payload into bytes. `live_smoke.rs` documents the separate, ignored,
operator-run test for actual generated speech and usage acknowledgement after
the staged daemon has been placed; it is not a network gate.
