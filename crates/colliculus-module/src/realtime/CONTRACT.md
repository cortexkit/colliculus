# Realtime contract facts

Registry sources inspected: `cortexkit-role-media-0.1.6`,
`cortexkit-role-media-conformance-0.2.3`, `cortexkit-role-routing-0.7.21`
and `subc-client-rs-0.38.5`. Paths below are relative to those unpacked
registry crate directories, not to a source checkout. Owner resolutions are
explicitly distinguished from registry facts; they do not change the pins.

**Transport is blocked.** The pinned SDK cannot receive a multi-frame request.
No wire shim is authorized. Dependency preparation and these facts do not
advertise streams or tokens before their implementations can serve them.

## 1. Expected kit failures

Source: `cortexkit-role-media-conformance-0.2.3/src/checks/stream_realtime.rs:4-35`
and `src/checks.rs` (`CASES` and `STREAM_REALTIME_CASES`). The current build does
not serve streams, tokens or calls. The expected-failure predicate matches
exactly these 27 cases, not prefixes:

- `stream_reply_envelope`
- `realtime_watch`
- `stream_input_limits`
- `stream_id_reuse_refused`
- `stream_first_frame_refused`
- `stream_restart`
- `stream_oversize_final_splits`
- `stream_partials_replace_finals_append`
- `stream_empty_result_needs_speech_check`
- `stream_remote_requires_decision`
- `stream_id_bounds`
- `realtime_token_uses_requested_model`
- `realtime_token_requires_decision`
- `realtime_token_refuses_unadmitted_principal`
- `realtime_token_bound_to_call`
- `realtime_token_within_max_ttl`
- `realtime_token_refuses_recorded_call`
- `call_started_replay_after_expiry`
- `call_started_refuses_swapped_vendor_call`
- `call_started_refuses_other_principal`
- `calls_scoped_by_principal`
- `call_ended_unrecorded`
- `ended_call_never_reattaches`
- `call_end_writes_one_record`
- `call_id_bounds`
- `stream_realtime_admission_lifecycle`
- `stream_realtime_renewal_lapse`

The same exported stream/realtime list includes `bias_trim_phrase_limit`,
`context_pack_admission` and `context_pack_if_version`; these must pass, as must
every other case. `NotApplicable` is never an expected failure. The 0.2.3
changelog adds request-derived usage preservation, not another live hook or
another expected failure.

## 2. Kit hooks and vendor seam

Sources: `cortexkit-role-media-conformance-0.2.3/src/subject.rs:118-287` and
`src/peers.rs:97-137`; comparison source:
`cortexkit-role-media-conformance-0.2.2/src/subject.rs:195-287`.

The available `MediaSubject` hooks are:

- `open_stream(principal, first_frame)`, `send_stream_frame(principal,
  stream_id, frame)`, `poll_stream(principal, stream_id)` and
  `close_stream(principal, stream_id)`;
- `refuse_next_stream(code)`, allowing only `realtime_lane_full` as a
  pre-acceptance refusal, not an engine failure;
- `open_watch(principal, call_id)` and nonblocking
  `poll_watch(principal, call_id)`;
- `call_as(principal, Request)` for token, attach and end requests, returning
  the unmodified RESPONSE envelope or a complete ERROR refusal;
- `configure_peers(RecordingRoutingPeer, RecordingVendor)`, `script_engine`,
  `engine_inputs`, `hold_engine`, `release_engine`, `advance_clock` and `restart`.

`StreamObservation` drains unwrapped events, retains the terminal RESPONSE
body, and records `closed`; restart closes without an answer. `ScriptStep`
includes `Partial`, `Final`, `Failure`, `Pause`, `Output` and `Progress`;
`Script` supplies measurements, vendor request id, decoded duration and speech
check. `RecordingVendor::open_session(session, token_ref, usage)` supplies the
synthetic binding/usage; `session` reads it back. `push_tool_call` and
`take_tool_calls` supply watch notifications. Adapter-hook errors must not
become wire refusals.

These hooks already existed in 0.2.2: **0.2.3 adds no `MediaSubject` hook**.
They describe the available seam, not a claim that the production assembly
already connects the recording peer to a live engine.

## 3. Unserved purpose and voice front

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:407-429` and
`src/realtime.rs:1-18`; `cortexkit-role-media-conformance-0.2.3/src/checks/stream_realtime.rs:636-645`.

**Stop check: passed.** Media defines closed purposes `voice_front` and
`dictation`, but names no refusal for an unserved purpose. The kit's token
request helper uses `dictation`; no case requires a successful `voice_front`
token. The campaign's `invalid_params {field: "purpose"}` for `voice_front`
is an owner-selected policy, not a refusal named by the media contract.

## 4. SDK transport and watch wire shape

Sources: `subc-client-rs-0.38.5/src/lib.rs:1921-1925,2089-2189,2983-3048`,
`src/consumer.rs:2723-2740`; watch body source:
`cortexkit-role-media-0.1.6/CONTRACT.md:8-14,438-441` and
`src/realtime.rs:86-107`.

**Stop check: failed; owner retained the blocker.** Blocked:
`subc-client-rs` 0.38.5 serves one request body per call and drops inbound
`StreamData`/`StreamEnd` (`src/lib.rs:1921-1925,2128-2140,2983-3048`);
the owner is asking SUBC for a release with inbound multi-frame support,
and no wire shim is authorized. `RequestCtx::request_payload` decodes one
FLAG_BINARY framed body; it is not an input-stream receiver. Sending several
unary calls is not an authorized replacement.

Outbound events and watch delivery **are supported**: keep the handler open,
call `RequestCtx::emit` for correlated `STREAM_DATA`, and observe cancellation.
The consumer's `subscribe` receives those events until a terminal/teardown.
`HandlerOutcome::Streamed` emits `STREAM_END`; a media stream's terminal answer
instead needs `HandlerOutcome::Response` with `{"result": answer}`, following
the media contract. Events are never result-wrapped.

For `realtime.watch`, the pushed frame is `STREAM_DATA`, with body
`{"type":"started"|"tool_call"|"ended", "call_id":string, "at_ms":integer}`.
`type` is open, so readers retain unknown strings. This is correlated with the
held watch request, not `ModuleHandle::push`'s uncorrelated `PUSH` frame.
Declare management `operation_delivery["realtime.watch"] = "watch"` and
non-serial concurrency. The SDK's re-exported manifest types support this;
`subc-protocol-0.36.3/src/manifest.rs:252-259,2843-2896` restricts the watch
hint to a query. No SDK or protocol pin is moved here.

## 5. Operations, limits and check order

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:127-134,157-174,243-279,377-441`,
`src/lib.rs:71-74`, `src/streams.rs`, `src/realtime.rs`.

**Open-kind stop check: failed, then resolved by the owner.** Media 0.1.6
does not choose the management kind of `media.stream_transcribe`. The owner
chose **mutate** because remembered stream ids, admissions and usage outlive
the call and a repeat gives `stream_id_reuse`. This is not a registry rule.
The declarations below are future implementation requirements, not operations
advertised by the current build:

| Operation | Management kind | Delivery | Payload bound |
| --- | --- | --- | --- |
| `media.stream_transcribe` | mutate (owner resolution) | multi-frame call; correlated events and terminal RESPONSE, not watch | audio frame: 2,097,152 decoded bytes (`CHUNK_MAX`); params/events/answer: 3,145,728 encoded bytes (`MESSAGE_MAX`) |
| `realtime.token` | query (contract explicitly forbids mutation replay) | unary RESPONSE | JSON params/result: 3,145,728 bytes; no separate binary payload |
| `realtime.call_started` | mutate (record/replay answer) | unary RESPONSE | same JSON budget; no separate binary payload |
| `realtime.call_ended` | mutate (record/replay answer) | unary RESPONSE | same JSON budget; no separate binary payload |
| `realtime.watch` | query (watch manifest requirement) | `delivery: watch`, correlated STREAM_DATA | same message budget; no separate binary payload |

Media 0.1.6 has no per-operation manifest `OperationPayload` descriptors or
binary stream-head encoding. The audio cap is not evidence that the pinned SDK
can transport those frames. The blocked transport work must pin the final
descriptor/encoding once the SDK can receive them; do not invent it here.

- Stream: validate first frame and submit-equivalent model/format/language/bias,
  id and decision rules; a refused first frame is ERROR, opens/writes nothing
  and remembers no id. Accepted ids survive restart for at least 3,600 seconds;
  repeats give `stream_id_reuse`. Seq starts at zero without gaps/repeats.
- Token: admit owner/context readers first, otherwise `unknown_agent` without
  any read/admission; then `call_id_reuse`; then members (decision required,
  unsupported model names `model`); then admission.
- Attach: first replay equal recorded requests, otherwise recorded/ended calls
  give `call_id_reuse`; then authenticate and check call/principal/expiry;
  then confirm vendor binding. Entry 6 gives the outcomes.
- End: idempotent ended answer; unknown calls write/release nothing but are
  remembered ended, preventing a token/attach for at least 3,600 seconds.
- Watch: admit only the recorded call's principal; otherwise `unknown_call`.

`realtime_lane_full` is a transient first-frame refusal in Streaming. The media
contract does not fix its relative position among other validation failures or
explicitly list it in Realtime. The owner's lane policy applies it to streams
and tokens: take a slot after validation, **before admission, store write or
vendor request**; full means none of those effects. Attach consumes its token's
existing in-memory slot; entry 6 gives the restart exception. No total order of unrelated
submit-equivalent validations is specified by this registry version.

## 6. Token lifetime and attach ordering

Source: `cortexkit-role-media-0.1.6/CONTRACT.md:407-437`.

The reference carries authenticated call/principal/agent/purpose/provider/model/
decision, expiry, token fingerprint and admission/account/credential pin facts.
Expiry is no later than issue plus the described `token_max_ttl_ms` **and** no
later than admission validity. The registry does not set a numeric TTL; the
owner selects `token_max_ttl_ms = 60,000`. Each repeat mints a new token,
reference and admission, keeps older tokens valid until expiry, and is not
mutation-replay cached. The contract says the token request "stores nothing".
Unattached tokens write no usage.

**Owner resolution of the persistence conflict:** no durable record of an
unattached token is permitted, including non-secret lifecycle bookkeeping.
Its lane slot and expiry timer are in memory only. On expiry that timer sends
`run_finished` once from memory. After restart no unattached tokens or their
slots are restored; their unrenewed admissions lapse at routing on their own.
A still-valid authenticated reference can attach after restart using its
embedded facts, taking a lane slot then. Durable state begins at attach:
recorded calls, admissions, vendor session, recorded answers and the
reference-authentication key survive restart. This replaces the earlier
durable-unattached-token recovery requirement; the minted vendor client secret
is never stored.

Attach order is:

1. Replay an equal recorded request unchanged, even after expiry, without
   reattaching. A differing request for an already recorded/ended call gives
   `call_id_reuse`; a token does not create a second call.
2. Unauthenticated, wrong-call, wrong-principal or expired refs give
   `token_call_mismatch`. Thus an attach arriving after reference expiry uses
   that code, not `vendor_call_mismatch`.
3. Confirm the vendor session was opened with the token fingerprint;
   otherwise `vendor_call_mismatch`.
4. Success records principal, answer and the original token admission, sends
   started, and renews it. The contract names **no refusal ordered after the
   binding check**. A failed terminal store write is the campaign's test path
   for a post-confirmation failure, not another listed contract refusal.

A refusal records, observes and releases nothing. Entry 12 records the owner's
replacement of the fixed attach grace; the expiry judgment occurs on arrival,
and an in-time binding check cannot outlive admission validity.

## 7. Realtime refusal codes and sample boundary

Source: `cortexkit-role-media-0.1.6/CONTRACT.md:407-441` (Realtime), with shared
`invalid_params {field}` in `CONTRACT.md:23-29`.

Realtime explicitly names these token refusals: `unknown_agent`,
`call_id_reuse`, `unsupported {field: "model"}`. Member validation additionally
uses the shared `invalid_params` rule (including missing `decision_id`).
Its admission can return `routing_refused` under Routing admissions; Realtime
does not enumerate the job path's catalog, credential, vault or storage codes.

Realtime explicitly names these attach refusals: `call_id_reuse`,
`token_call_mismatch` and `vendor_call_mismatch`. Expired references are covered
by `token_call_mismatch`; recorded equal requests replay instead of refusing.
Watch uses `unknown_call` and has open event types `started`, `tool_call`,
`ended`.

For the owner's phone sample policy, the resulting tags are `token_ok`,
`token_unknown_agent`, `token_call_id_reuse`, `token_unsupported`,
`token_realtime_lane_full`, `token_invalid_params` (only the refused
`voice_front` request), `token_vendor_unavailable`, `call_started_ok`,
`call_started_call_id_reuse`, `call_started_token_call_mismatch`,
`call_started_vendor_call_mismatch`, `call_ended_ok`, `watch_started`,
`watch_tool_call`, `watch_ended`. `routing_refused` comes from the inherited
admission path, not the explicit Realtime token list, and gets no additional
sample. This is a fixed illustrative set, not an exhaustive set of provider
refusals. Every example must use invented values.

## 8. Describe and token bias

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:56-106,407-408` and
`src/describe.rs`, `src/realtime.rs:9-18`.

An engine serving tokens is **kind `realtime`**, remote, with informative
call-audio formats; token matching does not compare those formats. It requires
group `realtime`, which covers tokens, attaches, endings and watch, and positive
`token_max_ttl_ms` and `call_silence_timeout_s` facts. Remote work also requires
`usage_feed`. Streams require `stream_transcribe` and `jobs`; do not advertise
either new group until its operations are implemented.

`TokenRequest` has only `call_id`, `agent_id`, `purpose`, `model` and
`decision_id`, rejects unknown fields, and **does not carry bias**. The optional
bias of `StreamRequest` is not a token member. Engine `bias_limit` does not
authorize adding that member to a token request.

## 9. Stream text budget, ending limits and failure

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:107-115,127-134,375-403`,
`src/lib.rs:71-74`, `src/streams.rs:67-92`;
`cortexkit-role-media-conformance-0.2.3/src/checks/stream_realtime.rs:436-499`.

The split limit is an **encoded message budget of 3,145,728 bytes**, not a
character count on `text`. Include event type, segment, words/timings and JSON
overhead. Drop an over-budget partial. Split a final at word boundaries into
consecutive fitting segments, preserving text/words exactly. The kit explicitly
requires every emitted final to fit that byte budget and an oversized terminal
answer to be an application/json output object. Partials replace within a
segment, finals append; numbering starts at zero. Empty/whitespace finals close
their segment with empty words but do not enter the nonempty answer segments.

Per-frame decoded audio is capped at 2,097,152 bytes; seq must be contiguous
from zero. Cumulative decoded bytes count against the engine's
`max_input_bytes`; decoded PCM duration counts against `max_duration_ms`.
A frame crossing either cumulative limit is not transcribed and ends the
stream with `input_too_large {field: "audio", limit}`. The contract adds no
fixed overall stream duration independent of those engine facts. Caller close
cancels; restart drops open streams without an answer and remembers their ids.

After acceptance a failure is a terminal RESPONSE with
`{"result":{"segments":[prior nonempty finals],"failure":failure}}`, no
`no_speech`; it is not a late ERROR discarding delivered finals. Failure has
`code`, `class`, `message`, optional `retry_after_ms` and code-specific `detail`.
No-speech success needs verified silence; without a speech check/verified
silence an empty result fails `engine_empty_result`. Started remote streams
write one usage record and release once, including `failed/module_restarted`
after restart; unstarted streams write no record.

## 10. Usage records without jobs or measurements

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:283-304`,
`src/usage.rs:59-145,167-254`, `src/errors.rs:86-112`.

**Stop check: passed**, also exercised by
`tests/contract_facts.rs::usage_checker_accepts_empty_non_job_restart_and_call_records`.
`check_usage_record` accepts no `job_id` when exactly one `stream_id` or
`call_id` is present; it accepts an empty `measurements` list; and it accepts
`status: "failed"` with a `module_restarted` failure. Failed status requires
failure; a call's normal terminal record is `status: "ended"` without failure.
Two work-id members or none are refused with `invalid_usage_record/work_id`.
The empty list means no measurement reported, not a measured zero.

Both records require a provider-unique `record_id` stable across feed
redelivery, `principal` equal to the caller, and exactly the corresponding
`stream_id` or `call_id` (no job id). They carry `decision_id` exactly when
admission carried it, provider/model, charge basis, times, terminal status,
selectors and measurements. Different attempts have different record ids.
Every started remote attempt writes exactly one immutable record after stop;
unattached tokens and refused/unstarted work write none. Contract admission
keys (`stream:`/`call:` hashes) are not a prescribed usage-record-id format.

## 11. Routing kinds and dual-kind engine resolution

Sources: `cortexkit-role-routing-0.7.21/src/placement.rs:1-16`,
`src/select_engine.rs:451-474`, `src/engine_declarations.rs`;
`cortexkit-role-media-0.1.6/CONTRACT.md:70-74,99-106`.

**Stop check: both kinds exist, but reachability failed; owner resolved the
declaration.** `placement::Kind` has `stream_transcribe` and `realtime`.
`select_engine` filters exact kind equality (`src/select_engine.rs:463`).
A realtime demand selects only declared realtime engines (then requirements,
privacy and reachability filters), never a stream_transcribe engine. Media
likewise says streams match stream_transcribe and tokens match realtime.

The owner therefore requires two distinct future OpenAI declarations:

| kind | provider | model | purpose |
| --- | --- | --- | --- |
| `stream_transcribe` | `openai` | `gpt-live-transcribe` | computer transcription stream |
| `realtime` | `openai` | `gpt-live-transcribe` | dictation token/call |

Both price against the same Fusiform row's `rate.input_audio.per_second`.
Realtime formats are informative call audio. Identity/duplicate checks use
`(kind, provider, model)`, so these are distinct engines. The token consumer
remains `colliculus.dictation_token` of kind `realtime`. The focused routing
test in `tests/contract_facts.rs` proves exact-kind filtering and accepts the
two declarations without advertising unsupported production engines.

Repository migration warning: `EngineRow::key` and the `EngineKey` alias in
`crates/colliculus-engines/src/rows.rs:21,60-63` currently use
`(provider, model)`. The engine implementation must migrate these keys and
their consumers to `(kind, provider, model)` before adding the realtime-kind
row. There is no `EngineKey` definition in colliculus-core at this revision;
any core changes discovered during that migration must be explicitly included
in the engine implementation's approved scope rather than added as an
unreviewed prerequisite.

## 12. Unattached admission validity and attach deadline

Sources: `cortexkit-role-media-0.1.6/CONTRACT.md:251-260,407-429`;
`cortexkit-role-routing-0.7.21/CONTRACT.md:1100-1102,1172-1189` and
`src/account.rs:309-335`;
`cortexkit-role-media-conformance-0.2.3/src/peers.rs:43-46,86-93`.

**Stop check: failed for the fixed 10-second grace; owner replaced that policy.**
Unattached token admissions are never renewed. A never-started pin lasts only
until the routing answer's `admission_valid_until_ms`; after started, the
running lease uses `lease_valid_until_ms`. Routing's contract gives no fixed
minimum admission duration. The kit peer defaults to **1,000 ms**, can be
configured shorter or longer, and independently checks token expiry against
admission validity. A fixed 60-second token plus 10-second grace is therefore
not guaranteed. `tests/contract_facts.rs` pins the peer's default and a changed
TTL; it does not assume a deployment's routing duration.

Owner replacement, superseding a fixed attach grace:

- Token expiry is `min(issue + token_max_ttl_ms, admission_valid_until_ms)`;
  do not renew an unattached admission.
- Judge expiry once, at `realtime.call_started` arrival. An in-time arrival
  holds its token's lane slot and admission while binding runs.
- The shared binding deadline is the token admission's own
  `admission_valid_until_ms`, **never later**. There is no fixed grace.
  The time between token expiry and admission validity is the available grace,
  possibly zero. Waiting behind another attach and credential reads consume
  that same bound.
- Binding confirmed before validity ends attaches, records, sends started,
  and renews like running work. Otherwise refuse `vendor_call_mismatch`, send
  one hangup for that vendor call, and free slot/admission once, recording and
  observing nothing for the refused attach.
- Replacement tests confirm before validity (attaches), after validity
  (refused, one hangup/release), and immediately under the kit's 1,000 ms
  admission (attaches). They do not require an admission to outlive its pin.

## WebSocket dependency preparation

Sources: `tokio-tungstenite-0.28.0/Cargo.toml:55-95`,
`src/tls.rs:94-128`; `reqwest-0.12.28/Cargo.toml:148-171`;
`webpki-roots-0.26.11/src/lib.rs:17-33`.

The engines crate uses `tokio-tungstenite` with defaults disabled and only
`connect` and `rustls-tls-webpki-roots` enabled. Reqwest's `rustls-tls` also
selects webpki roots. The locked 0.26.11 roots dependency re-exports the same
`TLS_SERVER_ROOTS` as locked webpki-roots 1.0.11, which reqwest uses; neither
uses the native certificate store. The HTTP upgrade request is caller-built
through `IntoClientRequest` and its mutable headers before `connect_async`.
`colliculus-engines/tests/websocket.rs` verifies custom headers on a loopback
upgrade and a two-way message exchange, without contacting a vendor. The
dependency adds no production live-engine advertisement or SDK wire shim.
