# Phone voice-message exchanges

Each JSON file is one illustrative management exchange. `request` is the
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

The tiny WAV illustrates binary transport and its SHA-256, not intelligible
speech. The result text and lifecycle snapshots illustrate independent replies,
not the transcript of those four PCM samples. The oversized submit refers to
a separate, hypothetical uploaded object. A real recording must be uploaded
and committed before submitting its object reference. The context version is
an opaque example shared by the full and unchanged replies.

`samples.rs` reads every JSON file, checks the required exchange tags, checks
each answer's frame shape, and round-trips request params and answers through
`cortexkit-role-media` types.
The framed append instead uses a strict `{upload_id, offset}` params type and
decodes its payload into bytes. `live_smoke.rs` documents the separate, ignored,
operator-run test for actual generated speech and usage acknowledgement after
the staged daemon has been placed; it is not a network gate.
