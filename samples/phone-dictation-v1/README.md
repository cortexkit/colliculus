# Phone dictation exchanges

Set: `phone-dictation-v1.4`. Token success includes `connect_url`.

Each JSON file is one management exchange generated from the served handler.
`request` is the
Callosum body, with the contract's qualified `method` and its `params`.
`frame` names the frame and `answer` is its body exactly as on the wire:
`response` carries `{"result": <answer>}` and `error` carries the bare refusal
`{code, message, detail}`, without an extra JSON-RPC wrapper. Lowercase
`stream_data` denotes a pushed `STREAM_DATA` frame from `realtime.watch`;
its body is the watch event itself, without a `result` envelope, and `request`
is the watch call that receives it.

The fixed generated tags are:

- `token_ok`
- `token_unknown_agent`
- `token_call_id_reuse`
- `token_unsupported`
- `token_realtime_lane_full`
- `token_vendor_unavailable`
- `token_privacy_local_only`
- `call_started_ok`
- `call_started_call_id_reuse`
- `call_started_token_call_mismatch`
- `call_started_vendor_call_mismatch`
- `call_ended_ok`
- `watch_started`
- `watch_ended`
- `usage_read_with_caller` for one completed dictation

These are independent snapshots, not a sequence to replay. Every id and secret
is invented. The successful token is for dictation. Voice-front token success,
readiness refusals and `tool_call` watch events are in `phone-voice-front-v1`.
Dictation sessions have no tools, so none is sampled here.

`crates/colliculus-module/tests/samples/served.rs` prepares an isolated real
assembly for each request, with the same scripted vendor boundary as the
`cortexkit-role-media-conformance` kit exercised by
`crates/colliculus-module/tests/kit.rs`.
Refusal scenarios use actual ended-call state, another call's
token or vendor binding, a full lane, a vendor mint that never replies, or the
person's setting that keeps live dictation on their devices.
Watch samples capture the real handler's initial pushed event for an attached
or ended call. No answer or reply envelope is constructed by the generator.
The dictation usage record keeps `reserved:callosum` as principal and shows the
agent stated when minting the token, plus the paired phone the daemon identified
on the relayed connection. Voice-message submits are in `samples/phone-voice-message/`.
The fixture sets a known feed ID in its test store so the usage reply is reproducible.

All replies pass through one documented normalization step,
`Normalization::apply`: minted secrets and authenticated token references
become `invented-not-a-valid-secret` and `example-token-reference`.
Timestamps shift from the fixture's zero epoch to `1800000000000`, preserving
their relative values. Caller-supplied call, agent and vendor ids are already fixed
by the requests. To replay an attach, fixture setup expands only the documented
`example-token-reference` placeholder into its freshly minted authenticated
reference. No envelope, refusal code, message, class or other answer field is
rewritten. The replay test compares the normalized answer bytes and the whole
canonical exchange file byte for byte with the committed sample.

To regenerate the answers and `SHA256SUMS`, run from the repository root:

```sh
cargo test --locked --all-features -p colliculus-module --test samples served::regenerate_phone_dictation_samples -- --ignored --exact
```

This maintainer command rewrites the samples in place and never contacts a
vendor. Run `cargo test --locked --all-features -p colliculus-module --test samples`
afterward to verify replay, contract types, the exact tag list and checksums.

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
