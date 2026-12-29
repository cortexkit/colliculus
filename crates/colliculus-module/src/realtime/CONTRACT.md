# Realtime contract facts

Registry sources inspected: `cortexkit-role-media-0.3.1`,
`cortexkit-role-media-conformance-0.3.2`, `cortexkit-role-routing-0.10.8`
and `subc-client-rs-0.38.5`. An entry that names an older version was read there
and still holds. Paths below are relative to those unpacked registry crate
directories, not to a source checkout. Owner resolutions are explicitly
distinguished from registry facts.

**Transport is supported.** Media 0.1.9 uses an open `media.stream_transcribe`
request and ordinary, individually answered `media.stream_audio` requests,
including an explicit end request. No inbound multi-frame receiver or wire shim
is needed. Dependency preparation and these facts do not
advertise streams or tokens before their implementations can serve them.

## 1. Media conformance coverage

Sources: `cortexkit-role-media-conformance-0.3.2/src/checks.rs` (`CASES` and
`STREAM_REALTIME_CASES`), `src/checks/live_calls.rs`,
`src/checks/gemini_live.rs`, `src/checks/openai_live.rs` and
`src/checks/privacy.rs`. All cases run through the production assembly with
vendor, core and runner boundaries scripted. The harness declares the
`gemini_live` model `gemini-live-1` and the `openai_live` model `gpt-live-1.2`,
so the kit runs every call case on both protocols; the GPT-Live sessions are
created on, and closed at, the kit's `RecordingVendor`. The kit takes one model
per protocol, so the stream and realtime cases run a second time with
`gemini-live-duplex-1` in place of `gemini-live-1`.

Every case must pass.

`stream_audio_before_open`, `stream_audio_open_grace` and
`stream_audio_ended_no_grace` check the open grace; `stream_audio_invalid_data`
also checks invalid base64 and oversize retries against exact cumulative limits.
All four run through the production stream service, with only the vendor boundary scripted.

## 2. Kit hooks and vendor seam

Sources: `cortexkit-role-media-conformance-0.3.2/src/subject.rs` and
`src/peers.rs`.

The available `MediaSubject` hooks are:

- `open_stream(principal, params)`, `poll_stream(principal, stream_id)` and
  `close_stream(principal, stream_id)`; audio and end requests go through
  `call_as` as ordinary `media.stream_audio` calls. `send_stream_frame` remains
  available but is deprecated in 0.2.5;
- `stream_audio_inputs(principal, stream_id)` observes decoded audio actually
  forwarded to the engine, in consumption order, excluding refused frames;
- `configure_voice_front(agent_id, unavailable_reason)` configures fork
  readiness (`None`, `fork_unsupported` or `fork_refused`);
- `configure_media_rule(kind, rule)` (0.2.20) sets the person's media rule in
  the running services, which share one set of rules; a restart would end the
  call that the kit expects to keep running;
- `refuse_next_stream(code)`, allowing only `realtime_lane_full` as a
  pre-acceptance refusal, not an engine failure;
- `open_watch(principal, call_id)` and nonblocking
  `poll_watch(principal, call_id)`;
- `call_as(principal, Request)` for audio/end, token, attach and call-end
  requests, returning the unmodified RESPONSE envelope or a complete ERROR refusal;
- `configure_peers(RecordingRoutingPeer, RecordingVendor)`, `script_engine`,
  `engine_inputs`, `hold_engine`, `release_engine`, `advance_clock` and `restart`.

`StreamObservation` drains unwrapped events, retains the terminal RESPONSE
body, and records `closed`; restart closes without an answer. `ScriptStep`
includes `Partial`, `Final`, `Failure`, `Pause`, `Output` and `Progress`;
`Script` supplies measurements, vendor request id, decoded duration and speech
check. `RecordingVendor::create_live_session(offer_sdp)` opens a GPT-Live
session, `script_live_usage` sets what the vendor reports for it,
`close_live_session` closes it and `live_sessions` reads them all back.
Adapter-hook errors must not become wire refusals.

## 3. Voice-front readiness

Source: `cortexkit-role-media-0.3.1/CONTRACT.md` (`media.realtime.token`).

The only purpose is `voice_front`; purposes are open strings, and any other one,
`dictation` included, is a permanent `unsupported {field: "purpose"}` where the
members are checked. Refusals before readiness come in the order of entry 5.
After catalog, price and credential checks a token request locates the head and
describes its runner. No head gives `front_unavailable {reason: "no_head"}`,
missing `fork_answer` gives `fork_unsupported`, as does a prepare the runner
refuses with `fork_unsupported` (a head that can't fork in its current state),
and any other refused prepare gives `fork_refused`. A transport, timeout or
failure to build the agent's front context pack is transient
`vendor_unavailable` with a 5,000 ms retry hint. A failed or refused summary,
chunk-line or board read only leaves that part out of the pack. None holds a lane
slot or admission.

During a call, on both protocols, `calls/call_fork.rs` replaces the fork before
the next question once the agent has finished a turn or its head has moved. It
also replaces it when a question is refused with `fork_ended`, `unknown_fork` or
`fork_base_unavailable`: those are all the refusals that mean this fork answers
no new question (`cortexkit-role-llm-runner-0.10.14/CONTRACT.md`, section 9.20).
Every fork is on the call's record before it is asked. If
no new one can be prepared, the old one answers.

## 4. SDK transport and watch wire shape

Sources: `subc-client-rs-0.38.5/src/lib.rs:1921-1925,2089-2189,2983-3048`,
`src/consumer.rs:2723-2740`; watch body source:
`cortexkit-role-media-0.1.10/CONTRACT.md:8-14,391-429,507-519` and
`src/realtime.rs:86-123`.

**Stop check: passed.** `subc-client-rs` 0.38.5 serves one request body per
call and drops inbound `StreamData`/`StreamEnd`
(`src/lib.rs:1921-1925,2128-2140,2983-3048`). Media 0.1.9 requires no such
inbound frames: keep the stream-open call alive and accept separate ordinary
`media.stream_audio` requests, each answered `{"result":{}}` once the provider
holds its frame. Audio is base64 JSON, not a FLAG_BINARY payload;
`RequestCtx::request_payload` is not used for it. An end is another audio
request with `{stream_id, seq, end: true}`; it is acknowledged separately
from the open call's terminal transcription answer. Cancelling the open
request closes the stream. Lookup is by principal and stream id, never route
or connection, so another connection by that principal can send audio.

Outbound events and watch delivery **are supported**: keep the handler open,
call `RequestCtx::emit` for correlated `STREAM_DATA`, and observe cancellation.
The consumer's `subscribe` receives those events until a terminal/teardown.
`HandlerOutcome::Streamed` emits `STREAM_END`; a media stream's terminal answer
instead needs `HandlerOutcome::Response` with `{"result": answer}`, following
the media contract. Events are never result-wrapped.

For `realtime.watch`, the pushed frame is `STREAM_DATA`, with body
`{"type":"started"|"tool_call"|"ended", "call_id":string, "at_ms":integer, "tool"?:string}`.
`type` and `tool` are open; `tool` is present only for `tool_call`, with known
values `ask` and `hand_off`. Readers retain unknown strings. This is correlated with the
held watch request, not `ModuleHandle::push`'s uncorrelated `PUSH` frame.
Declare management `operation_delivery["realtime.watch"] = "watch"` and
non-serial concurrency. The SDK's re-exported manifest types support this;
`subc-protocol-0.36.3/src/manifest.rs:252-259,2843-2896` restricts the watch
hint to a query. No SDK or protocol pin is moved here.

## 5. Operations, limits and check order

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:23-29,131-138,161-178,245-283,389-519`,
`src/lib.rs:71-74`, `src/streams.rs:12-35`, `src/realtime.rs`.

**Both stream operations are mutations:** media 0.1.9 explicitly makes both
stream operations **mutate**, as the contract owner had already ruled. The
current build declares the realtime operations as follows:

| Operation | Management kind | Delivery | Payload bound |
| --- | --- | --- | --- |
| `media.stream_transcribe` | mutate | open request; correlated STREAM_DATA and terminal RESPONSE, not watch | params/events/answer: 3,145,728 encoded bytes (`MESSAGE_MAX`); no separate binary payload |
| `media.stream_audio` | mutate | ordinary request; unary RESPONSE acknowledging `{}` | data: 2,097,152 decoded bytes (`CHUNK_MAX`); JSON params/result: 3,145,728 encoded bytes; no separate binary payload |
| `realtime.token` | query (contract explicitly forbids mutation replay) | unary RESPONSE | JSON params/result: 3,145,728 bytes; no separate binary payload |
| `realtime.call_started` | mutate (record/replay answer) | unary RESPONSE | same JSON budget; no separate binary payload |
| `realtime.call_ended` | mutate (record/replay answer) | unary RESPONSE | same JSON budget; no separate binary payload |
| `realtime.watch` | query (watch manifest requirement) | `delivery: watch`, correlated STREAM_DATA | same message budget; no separate binary payload |

All six operations use JSON and need no manifest `OperationPayload` binary
descriptor. Stream events and the terminal answer keep their separate budgets;
the audio cap is on decoded data, not its base64 representation.

- Locality first, for both stream operations: the owner's `stream_not_local`
  (permanent) rejects `reserved:callosum` or any route with a federated scope,
  before validation, lookup, window/size or lane checks; no admission or vendor
  connection is made. Media 0.1.9 pins computer-only local callers but does not
  name this provider code.
- Stream: validate open params and submit-equivalent model/format/language/bias,
  id and decision rules; a refused first frame is ERROR, opens/writes nothing
  and remembers no id. Accepted ids survive restart for at least 3,600 seconds;
  repeats give `stream_id_reuse`. Then `privacy_local_only` when the person
  keeps live dictation on their devices, before the lane slot and admission
  (`media.privacy.enforced`).
- Audio: `{stream_id, seq, data}` or `{stream_id, seq, end: true}`; seq begins
  at zero. At most eight requests may await replies. Buffer/reorder within
  next-expected seq through next-expected seq + 7; duplicates, repeats or an outside-window
  ninth chunk give permanent `stream_seq_mismatch`. Buffered frames do not
  advance the next expected seq until all predecessors arrive. Acknowledgement
  means the provider holds the frame, not necessarily that the vendor has
  consumed it. Pre-open held requests count toward the same eight-unanswered
  window; acceptance processes them in seq order under the normal window and
  cumulative limits.
- Open grace (`media.stream.scope`, `CONTRACT.md:420-429`): an id never accepted
  for this principal holds audio unanswered for up to 2,000 ms. Acceptance in
  time processes the held frames; a refused open or expiry answers each frame
  permanent `stream_closed`, without vendor audio or usage. Accepted, ended ids
  (including remembered ids after restart) refuse immediately. Hold at most
  four not-yet-opened ids per principal; a fifth refuses immediately. Another
  principal's id behaves exactly like an unknown id.
  **Owner resolution:** the contract leaves the deadline's start open. Each
  pending id uses one deadline, 2,000 ms from its first held frame; later frames
  share that deadline rather than extending retention. Tokio monotonic time
  (`Instant` and `sleep_until`) drives expiry independently of routing lease
  deadlines. For audio grace, acceptance is registration after synchronous
  validation, not a spending decision or vendor readiness.
  Registration transfers the held frames into the existing setup buffer, which
  acknowledges frames while Spending Tracker answers and while the vendor
  connects. It holds up to 4 MiB (4,194,304 decoded bytes) of answered audio,
  with each frame counting for at least 256 bytes. Ten seconds of 24 kHz mono
  16-bit audio take 480,000 bytes and fit in this buffer. A frame beyond that is held
  too, but keeps its reply until there is room, so the caller's window of eight
  slows it down; audio that fits the stream's limits is never refused for want of
  room. The same bound covers frames answered ahead of a missing one. The open
  call's separate `accepted` signal still reports vendor readiness. Later setup failures retain
  their existing failure handling; only pre-registration refusals reject the
  pre-open held requests as `stream_closed`.
- Invalid audio (`media.stream.audio`, `CONTRACT.md:398-410`): a frame above
  2,097,152 decoded bytes, or invalid standard padded base64, receives permanent
  `invalid_params {field: "data"}`. Refuse only that request: no vendor append,
  cumulative counter increment or seq advance; the stream stays open and that
  seq may be retried with valid data. This is distinct from crossing a
  cumulative engine limit, which ends the stream (entry 9).
- Token: one directory read serves the whole request: it admits the agent, and
  its entry names the agent in the call's context. Admit owner/context readers first, otherwise `unknown_agent` without
  any read/admission; then `call_id_reuse` for an ended call; then members
  (decision required, an unknown purpose names `purpose`, an unsupported model
  names `model`); then, on a repeat for a recorded call, another `model`,
  `agent_id` or `purpose` is a permanent `call_id_reuse` and the call goes on;
  then the protocol (an absent or empty `protocols` offers none) and, on
  `openai_live`, the offer; then `privacy_local_only` when the person keeps calls
  on their devices, without consuming the call id; then catalog, all row prices,
  credential and voice-front readiness (entry 3); then lane capacity, admission
  and the vendor create. A repeat passes the same privacy check on every
  protocol, before a recorded `openai_live` answer is returned or a `gemini_live`
  pass is renewed. The refused repeat ends nothing: the running call goes on
  (`media.privacy.enforced`).
- Packs: `context.for_agent` names all six kinds, with `remote_allowed` and
  `bias_remote: false` for a kind the person set no rule for. Pack and refusal
  read the rule through one function, because apps read a missing kind as
  `local_only`.
- Attach: first replay equal recorded requests, otherwise recorded/ended calls
  give `call_id_reuse`; then authenticate and check call/principal/expiry
  (`token_call_mismatch`); then the vendor's id must be the recorded one
  (`vendor_call_mismatch`). Only `gemini_live` has `call_started`; an
  `openai_live` call is attached by the vendor create.
- End: idempotent ended answer; unknown calls write/release nothing but are
  remembered ended, preventing a token/attach for at least 3,600 seconds.
- Watch: admit only the recorded call's principal; otherwise `unknown_call`.

`realtime_lane_full` is a transient first-frame refusal in Streaming. The media
contract does not fix its relative position among other validation failures or
explicitly list it in Realtime. The owner's lane policy applies it to streams
and tokens: take a slot after validation and voice-front runner work, **before
admission, store write or vendor create**. No slot is held across a runner call;
if the lane is full after prepare, the token's fork is ended. No total order of
unrelated submit-equivalent validations is specified by this registry version.

## 6. Record ids, admission keys and token references

Source: `cortexkit-role-media-0.3.1/CONTRACT.md` (`media.admission.keys`,
`media.realtime.token_ref`, `media.usage.attempt`).

**Owner reading:** the record id of an attached call includes `(principal,
call_id, provider, model)`. Call ids are principal-scoped, while record ids must
never identify different content. Including the principal preserves both rules
without a cross-principal refusal or revealing another caller's call id.
Colliculus hashes the canonical JSON object with these four keys using SHA-256
and the `call:` prefix. Reuse checks remain principal-scoped. Two principals may
use the same call id, with distinct records stable across feed redelivery.

The routing admission is keyed differently: its `conversation_key` is `call:`
plus the hash of `{call_id, principal}` alone, its id adds `/t/` and 32 random
hex characters, and every renewal repeats that key.

A `gemini_live` token reference carries authenticated call, principal, agent,
purpose, provider, model, decision, interaction id, expiry and admission/account
pin facts. The key that authenticates it survives restart. An `openai_live`
answer has neither a token nor a reference.

## 7. Records of the retired call protocol

Earlier versions ran calls over `openai_realtime`, phone dictation included.
`media.sqlite` can hold their records for 30 days after they ended. This version
opens no such call and has no code that reaches their vendor session; it only
reads the records. Start-up ends an unfinished one with the usage recorded so
far, releases its admission and ends its quick-question forks. Reading usage and
pruning treat the records like any other call's, and a watch or a repeated end
gets the recorded answer. The store's schema is unchanged, so the previous
version can still open it. `test-vectors/retired-calls-v1` holds rows that the
previous version wrote.

## 8. Describe and token bias

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:55-110` and
`src/describe.rs:5-45,54-146`, `src/realtime.rs:9-18`.

An engine serving tokens is **kind `realtime`**, remote, with informative
call-audio formats; token matching does not compare those formats. It requires
group `realtime`, which covers tokens, attaches, endings and watch, and positive
`token_max_ttl_ms` and `call_silence_timeout_s` facts. Remote work also requires
`usage_feed`. Streams require `stream_transcribe` and `jobs`; do not advertise
either new group until its operations are implemented.

`TokenRequest` rejects unknown fields and **does not carry bias**. The optional
bias of `StreamRequest` is not a token member. Engine `bias_limit` does not
authorize adding that member to a token request.

## 9. Stream text budget, ending limits and failure

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:111-119,131-138,389-458`,
`src/lib.rs:71-74`, `src/streams.rs:61-127`;
`cortexkit-role-media-conformance-0.2.7/src/checks/stream_realtime.rs`
(`stream_input_limits`, `stream_audio_crossing_frame`, `stream_oversize_final_splits`).

The split limit is an **encoded message budget of 3,145,728 bytes**, not a
character count on `text`. Include event type, segment, words/timings and JSON
overhead. Drop an over-budget partial. Split a final at word boundaries into
consecutive fitting segments, preserving text/words exactly. The kit explicitly
requires every emitted final to fit that byte budget and an oversized terminal
answer to be an application/json output object. A stream fails with
`vendor_malformed_reply` if the provider's draft of one item grows past the
budget. Partials replace within a
segment, finals append; numbering starts at zero. Empty/whitespace finals close
their segment with empty words but do not enter the nonempty answer segments.

Per-request decoded audio is capped at 2,097,152 bytes; seq is reordered within
the eight-frame window from zero (entry 5). Cumulative decoded bytes count against the engine's
`max_input_bytes`; decoded PCM duration counts against `max_duration_ms`.
A frame crossing either cumulative limit is refused in its own audio reply,
is not transcribed and ends the open request with
`input_too_large {field: "audio", limit}` and prior finals. The limits count
every accepted frame (`media.stream.limits`) once, from its arrival, also a frame
ahead of a missing one that is answered before its turn. So a success
answer is never taken back, and the crossing frame can be the missing one, with
the lower seq, when it no longer fits beside the frames already accepted. A frame
that doesn't fit when it arrives keeps its reply until its turn: accepted frames
before it still reach the vendor, frames after it never do. The contract adds no
fixed overall stream duration independent of those engine facts. A caller ends
with an ordinary audio request `{stream_id, seq, end: true}`; cancelling the
open request closes the stream at once, also while a write to the provider, a
renewal or an extension of the spending hold is on its way. A frame whose write
is interrupted that way gets `stream_closed`. Restart drops open streams without an answer
and remembers their ids.

After acceptance a failure is a terminal RESPONSE with
`{"result":{"segments":[prior nonempty finals],"failure":failure}}`, no
`no_speech`; it is not a late ERROR discarding delivered finals. Failure has
`code`, `class`, `message`, optional `retry_after_ms` and code-specific `detail`.
A caller that reads events slowly finds only the newest unsent partial of a
segment, because a partial replaces the earlier ones; finals are all kept, in order.
A stream whose permission runs out fails like a call (entry 12): `routing_refused`
with the last `routing_code` since the latest granted permission and the class of
that code, or `admission_lapsed` when routing gave none.
No-speech success needs verified silence; without a speech check/verified
silence an empty result fails `engine_empty_result`. Started remote streams
write one usage record and release once, including `failed/module_restarted`
after restart; unstarted streams write no record.

## 10. Usage records without jobs or measurements

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:287-371`,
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
Every started remote job, stream and attached call writes one immutable record after stop;
unattached tokens and refused/unstarted work write none. Contract admission
keys (`stream:`/`call:` hashes) are not a prescribed usage-record-id format.

An attached call always writes the routed model's ended record, even with no
measurements. Neither call model bills a second model, so a call has exactly one
record; `media.usage.attempt` asks for a companion record only when a second
model billed something. Finish and recovery publish the record atomically with the
ended answer, retaining already reported spend across restart.

Stream and call `run_finished` releases retry in tracked background tasks until
routing acknowledges them or retries expire at `lease_valid_until_ms`. Attempts
and retries do not delay media answers, hangup, transcript delivery or the
voice-front head-reader lease end. Each attempt is bounded by
`renewal_retry_ms.max(1)` and, while still valid,
the remaining lease; failed attempts wait that retry interval before trying
again, stopping at expiry.
During startup, recovery awaits one bounded attempt per pending record before
admitting callers; failed retries remain background work.
Every admission gets a first finish attempt even when it ends after expiry;
there are no further sends after expiry. The durable
`admission_release_attempted` marker distinguishes an expired first attempt from
an expired retry after restart. Acknowledged and exhausted releases share the
durable `admission_released` marker: neither needs further routing delivery.
The marker is written before call-end fork cleanup starts, and stream cleanup
is retained until the marker is written. Recovery skips marked releases while
still retrying pending fork ends. If the acknowledgement was lost or the marker
write failed, recovery resends the same stable event id; this is the at-least-once
window. Legacy terminal streams whose cleanup was already cleared are also
recovered when unmarked. These legacy streams already attempted release when
they ended, so expired ones are marked without another send. Unreadable stream
records are skipped because their admissions cannot be identified safely.
Legacy records without the marker decode
as not released. The marker is local lifecycle state, never usage-feed state.

Stream and call `admission_started` observations also retry independently in the
background, with a stable event id and the same retry interval. They stop on
acknowledgement, `admission_valid_until_ms`, or when the release begins. Starts do
not survive restart because streams cannot resume; only their releases recover.

Routing may answer any report `account_selection_unavailable` while it can't tell
yet whether Colliculus may report (`cortexkit-role-routing-0.10.8`, §9.2). Such a
report is kept and sent again under its event id after `retry_after_s`, or else
after the retry interval, until the lease expires. The finish waits for a start,
success or failure report that is kept this way; the release takes over a start
that the background task still holds. A success or failure report that got no
answer at all doesn't hold back the finish. A refusal that routing's contract calls
permanent ends the repeating of that report, the finish included. After the lease
expired, the finish is still owed its one try. An admission whose call could not be
recorded is released the same way, but nothing remembers it over a restart.

A job's kept reports are saved with its admission and go out before the finish in
the same way, also after a restart (`colliculus-core/src/routing/service.rs`). The
reports of a tool call's jobs go out in order through the call's own route
(`src/routing/service.rs`).

## 11. Routing kinds and dual-kind engine resolution

Sources: `cortexkit-role-routing-0.7.28/src/placement.rs:1-16`,
`src/select_engine.rs:451-474`, `src/engine_declarations.rs`;
`cortexkit-role-media-0.1.10/CONTRACT.md:68-76,100-110`.

**Stop check: both kinds exist, but reachability failed; owner resolved the
declaration.** `placement::Kind` has `stream_transcribe` and `realtime`.
`select_engine` filters exact kind equality (`src/select_engine.rs:463`).
A realtime demand selects only declared realtime engines (then requirements,
privacy and reachability filters), never a stream_transcribe engine. Media
likewise says streams match stream_transcribe and tokens match realtime.

The shipped OpenAI declarations distinguish stream and token work:

| kind | provider | model | work |
| --- | --- | --- | --- |
| `stream_transcribe` | `openai` | `gpt-live-transcribe` | computer transcription stream |
| `realtime` | `openai` | `gpt-live-1.2` | call over `openai_live` |
| `realtime` | `google` | `gemini-live-1` | call over `gemini_live` |
| `realtime` | `google` | `gemini-live-duplex-1` | call over `gemini_live` |

The transcription row is priced by `rate.input_audio.per_second`. The GPT-Live
row declares `rate.input_audio.per_second` and `rate.input_video.per_second`.
Realtime formats are informative call audio. Identity/duplicate checks use
`(kind, provider, model)`, so one model could serve both kinds. The routing
consumer for calls is `colliculus.voice_front_token`, kind `realtime`, with
`callosum` as selector. The focused routing test in `tests/contract_facts.rs`
proves exact-kind filtering and accepts dual-kind declarations.

## 12. Gemini Live calls

Sources: `cortexkit-role-media-0.3.1/CONTRACT.md` (Realtime and Routing
admissions) and `cortexkit-role-routing-0.10.8/CONTRACT.md` (admission validity
and renewal).
The following rules are for `gemini_live` only.

**One durable binding.** The phone must offer `gemini_live` on token requests,
including matching repeats. A refused protocol writes nothing and holds no
admission. After the budget hold, fork check and prepare, lane slot and routing
admission succeed, Colliculus persists one pending binding in `realtime_records`
before trying to create the interaction. The binding is keyed by transport
principal and `call_id` and records agent, model, purpose, first `decision_id`,
admission and hold ids, fork id and target, credential id and admission bound.
It records `interaction_id` once known and each pass's revoke suffix and vendor
expiry before returning that pass. The pass and `connect_url` are never stored
or logged. Revoke suffixes are secret, kept only to finish cleanup, and dropped
when revoked or when expired at the next write or end commit.

A matching repeat renews the call's one admission, mints a fresh pass for the same
interaction and reuses the budget hold, quick-question fork and lane slot. Changing
agent, model or purpose is refused `call_id_reuse` and the call goes on. A repeat's
own `decision_id` is only checked for its length: the first one still owns the hold
and usage. If a reply was lost to the caller but Colliculus knows the interaction
id, the repeat reuses it. If Colliculus itself lost the create reply and cannot
know the id, it ends the binding and refuses later requests with `call_id_reuse`
rather than risking a second paid interaction. A mint failure after a known
create does not require another create.

**Renewal, attach and pass bounds.** Only a repeat of `realtime.token` renews the
call's admission, once each, before and after `call_started`; `call_started`,
reports, tool calls and timers never do. The renewal uses mode renew, the pin of
routing's latest answer, no `decision_id`, and the id `<admission_id>/renew/<n>`
counted from 1. The number is stored before the request goes out, so a refused or
unanswered renewal uses it up. The bound is `admission_valid_until_ms` of the
latest answer before attach and `lease_valid_until_ms` after it. A call that the
phone never reports as started has a fixed end as well: two minutes after its first
pass it ends like one whose admission lapsed, whatever the caller repeats. By then
the phone can already talk to Google, and nothing counts or limits what that costs.
The media contract lets the provider end a call (`media.realtime.lapse`), and none of
the test cases in `cortexkit-role-media-conformance` keeps an unstarted call longer
than a few seconds.

If routing refuses the renewal, answers another account or credential, or doesn't
answer in time, the repeat gets `routing_refused` and no pass, and the call goes on
with the permission it had. The refusal carries `routing_code` and the class of that
code when routing gave one, and is transient otherwise. A call that ends while a
renewal is on its way releases its admission after the reply.

`call_started` takes an authentic, unexpired reference for the binding and requires
`vendor_session_id` equal to `interaction_id`. It turns the binding into the call
record and sends started on the original admission in the background.

The answer's `expires_at_ms` is the exact millisecond minimum of issue time
plus `token_max_ttl_ms` and the current bound. Only Google's `expire_time`
rounds up to the next whole second; keep that vendor expiry for cleanup, so a
pass still usable during the fractional-second gap can be revoked. Do not start
minting at or after the exact bound (`admission_lapsed`). Pass expiry limits
connects, not an already open call.

**Live 1 pricing.** The model is offered only with a price for everything that it
can use, the camera's pictures included: `rate_keys` of its row name all nine rates.
The budget hold and its extensions are priced from the `google/gemini-live-1` row
alone and count the camera as on.

**Two models.** `google/gemini-live-1` and `google/gemini-live-duplex-1` share
everything in this section except what is named here. `LiveModel` in the
engines crate decides each difference. The model is fixed when the binding is
created; a repeat that names the other one is refused `call_id_reuse`, like any
other model.
Google takes nothing into a running Duplex call except tool results
(`media.realtime.say` names this case), so on Duplex:

- No `say` is ever sent. `voice_front.reply` stores the message in the
  binding's `replies`, in arrival order, under the hand-off it answers, whichever
  of its sends the message names: a hand-off that followed the agent to another
  session went out again under a new id. A final answer removes that hand-off's
  progress notes the voice hasn't been given.
- The voice has the extra tool `check_replies`, without arguments. It is
  answered under the commit lock, so a message can't arrive and the call can't
  end meanwhile. It gives out held messages oldest first, whole, as many as fit
  into the 16,384 bytes of a tool result, and says when more is waiting. A single
  message is cut to fit. Then it states what is known about the requests: none
  passed on, all answered, or how many are answered, open or not confirmed as
  passed on. A message counts as given out once that is committed; an equal
  repeat of the `tool_call_id` returns the kept result. A check that arrives after
  the 15 seconds the contract gives a tool call gives nothing out, because the
  phone has answered the voice itself by then. Like `wait_for_user`, a check sends no `tool_call` watch event.
- The prompt and the `hand_off` result say that the person can ask for the
  answer, not that it will be read out.
- The messages' texts are cleared with the transcript's texts after the end.
  What the voice never fetched is in the agent's chat anyway.

A build that knows only Live 1 opens a store with a Duplex call. It ignores
`replies`, which matter only while the call runs, and ends an unfinished call like
any other. But it reads that call's usage by the rule for Live 1, so the usage
record names sound tokens where Google bills seconds. A Duplex call that had
already ended when that build opened the store keeps its record with the seconds.

**Duplex pricing and usage.** Google bills sound and picture by the second, and
only text and thoughts by the token. The end total and running totals carry
`total_audio_seconds` and `total_audio_video_seconds`, which exclude each other.
All measurements are billed with source `vendor_reply`:

| role | unit | quantity |
| --- | --- | --- |
| `input_audio` | second | audio-only plus audio-with-video seconds |
| `input_video` | second | audio-with-video seconds, priced as an addition |
| `input` | token | text input less cached text |
| `cache_read` | token | cached text |
| `output` | token | text output |
| `reasoning` | token | thoughts |

Sound and picture tokens are covered by the seconds and are neither billed nor
logged as dropped. A missing breakdown must not raise the charge: input or
output tokens without one are not billed, and cached tokens of an unnamed kind
count as cached text, up to the text there was. A usage report without either
seconds total isn't a total for the call and is skipped, so such an end report
leaves the record on the newest running total, marked incomplete. Seconds are
summed exactly in nanoseconds, the nine decimals a quantity can carry. They come
from Google, but through the phone. So a quantity of seconds is cut to the length of
the call plus five seconds, because the phone connects a moment before it reports the
start, and a record with a cut quantity is marked incomplete. The source stays
`vendor_reply`, as `media.realtime.report` and `media.usage.decimal` have it.

The model is offered only with all six rates priced. Its minute estimate counts
60 seconds of sound with the camera on, plus the token quantities in
`gemini_live::duplex_minute`.

**Relay.** `realtime.tool_call` and `realtime.call_report` are changes; token
remains a query and watch remains watch-delivered. The new relay operations
admit only the recorded principal of a `gemini_live` voice-front call; they
return `unknown_call` for a pending binding. `realtime.tool_call` replays by
`tool_call_id` and the original name and arguments, without extending the
first request's deadline. `realtime.call_report` (262,144 encoded bytes)
acknowledges `seq` and applies an unseen sequence once, even out of order. The
phone sends one about every ten seconds during the call, with the lines finished
since the last.
Conflicting applied bodies are refused. Transcript lines deduplicate by
`line_id`, retaining the first applied text and speaker. Watch replays
unacknowledged `say` events until a report lists their ids in `said` or the
call ends. `realtime.call_ended` (1,048,576 encoded bytes) applies reports in
`final` by their original sequence before committing; the applied body stands
if a carried sequence conflicts. After the commit, late reports acknowledge
without applying, late tool calls answer `is_error: true` without running
anything, and a repeated end returns the stored answer without reapplying `final`.

The usage reader follows the engine's reporting rule. The kit's fake vendor
uses `kit_turn` for per-turn amounts and `kit_totals` for end-of-call totals;
its fake Gemini engine must supply that rule through the test engine seam, not a
kit-specific module code path. Live 1 uses the Google envelopes in production
and in its wire fixtures: use the highest-sequence `interaction.completed`
usage if present, otherwise the last usage-bearing `interaction.status_update`
by sequence and position, otherwise sum `usage_update` deltas. Only applied
reports count, and without completed totals usage is incomplete.

**A request of unknown fate.** `hand_off` answers "Passed on" as soon as the runner
has taken the request, before the agent's session has it. If nobody can tell later
whether it arrived, the voice is told "Delivery not confirmed." On Live 1 a `say`
event brings it, unless the agent has replied to the request meanwhile. On Duplex
`check_replies` counts the request as not confirmed. A request that arrived stays
"Passed on", also when its run can't be read afterwards.
An `openai_live` call follows the same rule. Its voice is told by commentary on
that request, once and as for a request that didn't get through, that it may not have
reached the agent. A progress note counts as a reply, too. The request goes on holding
off the end for silence, because the agent may still answer it.

**End and recovery.** An end while pending commits its reason and cleanup
duties, answers `ended` and writes no usage. A lapse before `call_started` is such
an end, without a failure. If the phone had been given a pass, one log line with the
ids and the code `spend_unknown` says that nobody here knows whether it was used. An
attached call that lapses ends with a failure on
its `ended` event and every later ended answer (`media.admission.lapse`,
`media.realtime.end`), on both protocols: `routing_refused` with routing's last
`routing_code` since the latest granted permission, or `admission_lapsed` when
routing gave none. A `gemini_live` call whose phone asked for no renewal since then
carries none, because the phone has gone and nothing failed. The usage record stays `ended` without a failure. An end by
the person or by silence carries none. The phone ends a silent `gemini_live` call
after `call_silence_timeout_s`. In case it doesn't, the module ends the call after
five minutes without a new transcript line, a new tool call or a message from the
agent. Usage events don't count, because they can come during silence, too. A
phone that can't reach the computer loses its permission long before that. Later token
requests get `call_id_reuse`; only a request that was being answered when the admission
lapsed gets `admission_lapsed`.
An `openai_live` call can lose the account's credit while it runs. OpenAI's error
event with `insufficient_quota` or `credit_balance_exhausted` is then remembered
until the voice speaks again. A call that ends before that, for any reason but
`realtime.call_ended`, silence included, ends with `vendor_billing`, and routing
gets `credential_refused` before the finish, as after a refused session create. A
`gemini_live` call can't do the same: the phone holds the vendor's connection, and
none of its requests has a member for a vendor's error.
For attached calls, usage, the terminal answer and cleanup duties commit
together before the `ended` watch event. The pending and attached paths revoke
unexpired passes and release routing before ending the fork. A known interaction
has a separate cancel duty with a persisted retry-window anchor. Success or a clear
refusal by Google settles a cancel or a revoke. After anything else, such as `busy`,
a timeout, a lost connection, a 429 or 5xx, or a key that can't be read now, it is
tried again 30 seconds later: a cancel until its window of an hour has passed, a
revoke until the pass has expired by itself. Attached teardown brings the message
about the call to the agent and ends the voice-front lease. Restart
ends nonterminal bindings and calls in the module, and every ended answer of such
a call carries the failure `module_restarted`; for committed ends, it
resumes only outstanding duties without changing the answer or recording
usage again.

**The message about a call.** Both protocols keep the conversation on the running
call's record. GPT-Live checkpoints the newest 80,000 bytes of text and hand-off
progress; at the end it replaces that checkpoint with the message in the same
transaction. For both protocols the message is a duty of the call's record
(`Record::end_message`). When you hang up, your Fonso gets the conversation
as soon as it can work again. With an older Agent Coordination or Chat Views,
it only gets the conversation if it can work when you hang up.

Colliculus hands the message to Agent Coordination with `voice.call_deliver`
when the verified `agent-orchestrator/v1` owner declares `voice-call-delivery/v1`
and the verified notice display owner declares `voice-call-wake/v1`. A running
older peer selects the direct route. A stopped peer or an unreadable catalog
keeps the message queued. Once queued, Colliculus does not send it directly.
It tries to write the card before ending the lease, under `vf-<64 hex digits>-card`,
and includes a `notice_record` with writer `colliculus` only if the write succeeded.
If the peers are ready, the handover starts before ending the lease. Neither an
open handover nor its retries hold the lease. Every try uses one `-end` send id,
the recorded end time and the same text and card pointer. Acknowledgement,
including a duplicate acknowledgement, and terminal refusals delete the saved
words. Other outcomes retry after increasing pauses from five seconds up to
30 minutes, across restarts, for 24 hours after the call. Colliculus does not ask
about delivery after acceptance or change the card's `passed_on` list.

**Direct delivery.** The lease is the call's permission to send into the agent's session and to
ask about that. Only the person's app grants it, never again for an ended call, and
it lapses two minutes after the app last renewed it. So the message has at most 90
seconds after the call's end. `Arrival` in `peers/runner.rs` says whether a message,
or a request passed on during a call, reached the agent's session; `pending` is not
there yet. The call's card is written, then the message is sent, and the runner is
asked about it after pauses of 5, 10, 20 and 40 seconds. A message that certainly
did not arrive is sent once more after 5 seconds, to wherever the agent is then,
under the next id (`-end`, then `-end-2`), with the card written again under that
id. That isn't done for `host_refused`, `routing_refused` and `run_failed`, which
don't pass within the time, nor for one of unknown fate. A lost answer is asked for
by the same id first. A `scope_owner_mismatch` ends the tries, because the
permission is over. Whatever came out, the message's texts are then deleted and the
lease ends; a message that isn't known to have arrived leaves one log line with the
reason's code. After a restart the same goes on for what is left of the 90 seconds,
and after them the texts are deleted unsent. The lease is ended by the call's own
id, so a newer call with the same agent keeps its lease.
The saved delivery choice survives restart. Builds that predate `Record::end_message`
can still read the call row, but do not resume coordinated handovers.

**Deletion.** `realtime_records` and `realtime_ended_calls` rows are deleted 30
days after the end. A record stays while it runs, while its clean-up mark is set
(finish report, spend hold, unexpired phone passes, conversation forks, a vendor
cancel still being retried, message about the call, head-reader lease), while a stream's
release is unacknowledged, and while recovery would still write its usage entry.
An ended mark stays as long as its call's record. Rows that stay
are looked at again after an hour. The rows hold no spoken text by then: it goes
with the message about the call.

## WebSocket dependency preparation

Sources: `tokio-tungstenite-0.28.0/Cargo.toml:55-95`,
`src/tls.rs:70-134`; `reqwest-0.12.28/src/async_impl/client.rs:641-681`;
`cortexkit-tls-0.1.1/README.md`.

The engines crate uses `tokio-tungstenite` with defaults disabled and only
`connect` and `__rustls-tls` enabled, and reqwest with
`rustls-tls-manual-roots-no-provider`. Neither brings a certificate list, so a
plain `connect_async` to a `wss://` address, or a client built without TLS
settings, refuses every server. `colliculus-engines/src/tls.rs` supplies the
settings of every connection to a provider from `cortexkit-tls`: the built-in
webpki roots decide first, and the computer's own certificate list is asked only
when they don't know the issuer. The same module asks for the proxy that is set
on the computer for each new connection, and a failing proxy fails the
connection. The connection to the local daemon uses none of this. The HTTP
upgrade request is caller-built through `IntoClientRequest` and its mutable
headers before `tls::websocket`, the only way to open a WebSocket to a provider.
`colliculus-engines/tests/websocket.rs` verifies custom headers on a loopback
upgrade and a two-way message exchange, without contacting a vendor. The
dependency adds no production live-engine advertisement or SDK wire shim.
