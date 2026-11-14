# Phone dictation exchanges

Each JSON file is one illustrative management exchange. `request` is the
Callosum body, with the contract's qualified `method` and its `params`.
`frame` names the frame and `answer` is its body exactly as on the wire:
`response` carries `{"result": <answer>}` and `error` carries the bare refusal
`{code, message, detail}`, without an extra JSON-RPC wrapper. Lowercase
`stream_data` denotes a pushed `STREAM_DATA` frame from `realtime.watch`;
its body is the watch event itself, without a `result` envelope, and `request`
is the watch call that receives it.

The fixed illustrative tags are:

- `token_ok`
- `token_unknown_agent`
- `token_call_id_reuse`
- `token_unsupported`
- `token_realtime_lane_full`
- `token_front_unavailable`
- `token_vendor_unavailable`
- `call_started_ok`
- `call_started_call_id_reuse`
- `call_started_token_call_mismatch`
- `call_started_vendor_call_mismatch`
- `call_ended_ok`
- `watch_started`
- `watch_tool_call`
- `watch_ended`

These are independent snapshots, not a sequence to replay. Every id and secret
is invented. The successful token is for dictation; the `voice_front` refusal
illustrates an unserved purpose. `watch_tool_call` illustrates an open contract
event shape, not voice-front support or a tool the phone should execute.

The phone opens its vendor session using the minted secret and reports the
vendor call id with `realtime.call_started`. **The phone must close its own
session if `realtime.call_started` is refused or unanswered.** An unconfirmed
vendor call is not evidence that colliculus attached or will close it. On a
successful attach, the phone watches the call and reports `realtime.call_ended`
when it closes its session.

`crates/colliculus-module/tests/samples.rs` pins the exact tag set, round-trips
request params and frame bodies through the media contract types, and checks
that `SHA256SUMS` covers every file here except itself, including this README.
The separate ignored `live_stream` integration test is operator-only: it opens
one computer dictation stream after routing selects `openai/gpt-live-transcribe`.
It does not open phone sessions or exercise the voice front.
