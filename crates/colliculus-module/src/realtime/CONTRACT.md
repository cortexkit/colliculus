# Realtime contract facts

Registry sources inspected: `cortexkit-role-media-0.1.11`,
`cortexkit-role-media-conformance-0.2.8`, `cortexkit-role-routing-0.7.28`
and `subc-client-rs-0.38.5`; for `media.privacy.enforced` and the kit cases,
`cortexkit-role-media-0.2.3` and `cortexkit-role-media-conformance-0.2.20`. Paths below are relative to those unpacked
registry crate directories, not to a source checkout. Owner resolutions are
explicitly distinguished from registry facts.

**Transport is supported.** Media 0.1.9 uses an open `media.stream_transcribe`
request and ordinary, individually answered `media.stream_audio` requests,
including an explicit end request. No inbound multi-frame receiver or wire shim
is needed. Dependency preparation and these facts do not
advertise streams or tokens before their implementations can serve them.

## 1. Expected kit failures

Sources: `cortexkit-role-media-conformance-0.2.20/src/checks.rs` (`CASES` and
`STREAM_REALTIME_CASES`), `src/checks/gemini_live.rs`,
`src/checks/openai_live.rs` and `src/checks/privacy.rs`. All cases run through the production assembly
with vendor, core and runner boundaries scripted. The harness declares the
`openai_live` model `gpt-live-1.2` so the kit's `openai_live` cases run; its
GPT-Live sessions are created on, and closed at, the kit's `RecordingVendor`.
No case is expected to fail: every kit case must pass. The kit test keeps an
expected-failure list in the code equal to the entries listed here (there are
none) and fails if a listed case passes, so a case may only be listed here
with what it needs while its path is not built yet.

`NotApplicable` is never an expected failure.
Kit 0.2.6 adds `stream_audio_before_open`, `stream_audio_open_grace` and
`stream_audio_ended_no_grace`; `stream_audio_invalid_data` also checks invalid
base64 and oversize retries against exact cumulative limits. All four run
through the production stream service, with only the vendor boundary scripted.

## 2. Kit hooks and vendor seam

Sources: `cortexkit-role-media-conformance-0.2.7/src/subject.rs:118-308` and
`src/peers.rs:97-137`.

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
check. `RecordingVendor::open_session(session, token_ref, usage)` supplies the
synthetic binding/usage; `session` reads it back. `push_tool_call` and
`take_tool_calls` supply watch notifications. Adapter-hook errors must not
become wire refusals.

The new hooks have default unsupported implementations. They describe the
available seam, not a claim that the production assembly
already connects the recording peer to a live engine.

## 3. Voice-front readiness

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:23-53,462-488` and
`src/realtime.rs:1-18`; `cortexkit-role-media-conformance-0.2.7/src/subject.rs:196-204`.

Media defines closed purposes `voice_front` and `dictation`, and permanent
`front_unavailable {reason}` with an open reason string. Production declares
`voice-front/v1`. After reader, reuse, member, purpose/model, catalog, price
and credential checks, voice-front tokens locate the head and describe its
runner. No head gives `no_head`, missing `fork_answer` gives `fork_unsupported`,
as does a prepare the runner refuses with `fork_unsupported` (a head that can't
fork in its current state), and any other refused prepare gives `fork_refused`.
A transport, timeout or failure to
build the agent's front context pack is transient `vendor_unavailable` with a
5,000 ms retry hint. A failed or refused summary, chunk-line or board read only
leaves that part out of the pack. None holds
a lane slot or admission. Dictation skips the core and runner readiness work.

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
  validation and lane reservation, not vendor readiness.
  Registration transfers the held frames into the existing setup buffer, which
  acknowledges held frames while the vendor connects. The open call's separate
  `accepted` signal still reports vendor readiness. Later setup failures retain
  their existing failure handling; only pre-registration refusals reject the
  pre-open held requests as `stream_closed`.
- Invalid audio (`media.stream.audio`, `CONTRACT.md:398-410`): a frame above
  2,097,152 decoded bytes, or invalid standard padded base64, receives permanent
  `invalid_params {field: "data"}`. Refuse only that request: no vendor append,
  cumulative counter increment or seq advance; the stream stays open and that
  seq may be retried with valid data. This is distinct from crossing a
  cumulative engine limit, which ends the stream (entry 9).
- Token: admit owner/context readers first, otherwise `unknown_agent` without
  any read/admission; then `call_id_reuse`; then members (decision required,
  unsupported model names `model`); then purpose/model compatibility, the
  protocol and, on `openai_live`, the offer; then `privacy_local_only` when the
  person keeps this kind of media on their devices (`stream_transcribe` for
  dictation, `realtime` for calls), without consuming the call id; then catalog,
  all row prices (including the row's transcription model), credential and
  voice-front readiness (entry 3); then lane capacity, admission and mint.
  A repeat passes the same privacy check on every protocol, before a recorded
  `openai_live` answer is returned or a `gemini_live` pass is renewed. The
  refused repeat ends nothing: the running call goes on (`media.privacy.enforced`).
- Packs: `context.for_agent` names all six kinds, with `remote_allowed` and
  `bias_remote: false` for a kind the person set no rule for. Pack and refusal
  read the rule through one function, because apps read a missing kind as
  `local_only`.
- Attach: first replay equal recorded requests, otherwise recorded/ended calls
  give `call_id_reuse`; then authenticate and check call/principal/expiry;
  then confirm vendor binding. Entry 6 gives the outcomes.
- End: idempotent ended answer; unknown calls write/release nothing but are
  remembered ended, preventing a token/attach for at least 3,600 seconds.
- Watch: admit only the recorded call's principal; otherwise `unknown_call`.

`realtime_lane_full` is a transient first-frame refusal in Streaming. The media
contract does not fix its relative position among other validation failures or
explicitly list it in Realtime. The owner's lane policy applies it to streams
and tokens: take a slot after validation and voice-front runner work, **before
admission, store write or vendor mint**. No slot is held across a runner call;
if the lane is full after prepare, the token's fork is ended. Attach consumes its token's
existing in-memory slot; entry 6 gives the restart refusal. No total order of unrelated
submit-equivalent validations is specified by this registry version.

## 6. Token lifetime and attach ordering

Source: `cortexkit-role-media-0.1.10/CONTRACT.md:462-506`.

The reference carries authenticated call/principal/agent/purpose/provider/model/
decision, expiry, token fingerprint and admission/account/credential pin facts.
Expiry is no later than issue plus the described `token_max_ttl_ms` **and** no
later than admission validity. The registry does not set a numeric TTL; the
owner selects `token_max_ttl_ms = 60,000`. Each repeat mints a new token,
reference and admission, keeps older tokens valid until expiry, and is not
mutation-replay cached. Every voice-front repeat prepares its own fork, named
by its own reference; attach uses that reference's fork. A never-attached fork
is ended best effort at token expiry once no in-time attach is binding. The
contract says the token request "stores nothing".
Unattached tokens write no usage. Served token replies and the phone-dictation
samples include media 0.1.9's optional `connect_url`, now accepted by the phone
reader (`media.realtime.token`, `CONTRACT.md:462-469`). It is the WebRTC offer
address from the same catalog base used to mint the key: `<base>/realtime/calls`
for OpenAI. The member is omitted unless the URL is HTTPS with a host and at
most 2,048 bytes.

**Owner resolution of the persistence conflict:** no durable record of an
unattached token is permitted, including non-secret lifecycle bookkeeping.
Its lane slot, expiry timer, minted session id, base, credential id and admission
are in memory only. On expiry, once no in-time attach is waiting or running,
the timer frees the slot and forgets the token, without `run_finished`:
unattached admissions lapse at routing (`cortexkit-role-media-0.1.10/CONTRACT.md:497`).
After restart no unattached tokens or their
slots are restored; their unrenewed admissions lapse at routing on their own.
Under recorded supplied ruling 3 item 2, binding compares the mint's held
session id with `session.updated` from a no-op `session.update` on the
server-side connection (VENDOR.md item 1). After restart that held id is gone:
even a still-valid reference is refused `vendor_call_mismatch` with no slot,
connection, hangup or record. This supersedes the earlier restart-attach
exception. Durable state begins at attach:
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
   otherwise `vendor_call_mismatch`. The owner-selected proof is session-id
   equality as above; a different id closes only colliculus's connection and
   sends no hangup, because that is not colliculus's call.
4. Success records principal, answer and the original token admission, sends
   started, and renews it. The contract names **no refusal ordered after the
   binding check**. A failed terminal store write is the campaign's test path
   for a post-confirmation failure, not another listed contract refusal.

A refusal records, observes and releases nothing. Entry 12 records the owner's
replacement of the fixed attach grace; the expiry judgment occurs on arrival,
and an in-time binding check cannot outlive admission validity.

**Owner reading of media 0.1.10:303:** attached-call record ids include
`(principal, call_id, provider, model)`. Call ids are principal-scoped (:488),
while record ids must never identify different content (:303-304). Including
principal preserves both rules without a cross-principal refusal or revealing
another caller's call id. Colliculus hashes the canonical JSON object with
these four keys using SHA-256 and the existing `call:` prefix. Token and attach
reuse checks remain principal-scoped; no new refusal follows binding. Two
principals may attach the same call id, with distinct records stable across
feed redelivery. Kit 0.2.7's `calls_scoped_by_principal` uses dictation; its new
voice usage cases compare distinctness and stability, not exact id bytes.

## 7. Realtime refusal codes and sample boundary

Source: `cortexkit-role-media-0.1.10/CONTRACT.md:462-519` (Realtime), with shared
`invalid_params {field}` in `CONTRACT.md:23-29`.

Realtime explicitly names these token refusals: `unknown_agent`,
`call_id_reuse`, `unsupported {field: "model"}` and permanent
`front_unavailable {reason}` (open reason; entry 3 lists readiness outcomes).
Member validation additionally uses the shared `invalid_params` rule
(including missing `decision_id`).
Its admission can return `routing_refused` under Routing admissions; Realtime
does not enumerate the job path's catalog, credential, vault or storage codes.

Realtime explicitly names these attach refusals: `call_id_reuse`,
`token_call_mismatch` and `vendor_call_mismatch`. Expired references are covered
by `token_call_mismatch`; recorded equal requests replay instead of refusing.
Watch uses `unknown_call` and has open event types `started`, `tool_call`,
`ended`.

For the owner's phone sample policy, the resulting tags are `token_ok`,
`token_unknown_agent`, `token_call_id_reuse`, `token_unsupported`,
`token_privacy_local_only`, `token_realtime_lane_full`, `token_front_unavailable` (only the refused
`voice_front` request), `token_vendor_unavailable`, `call_started_ok`,
`call_started_call_id_reuse`, `call_started_token_call_mismatch`,
`call_started_vendor_call_mismatch`, `call_ended_ok`, `watch_started`,
`watch_ended`. Tool-call watch events belong to the deferred voice front and
are not generated by the served dictation handler. `routing_refused` comes from
the shared `route.account_for` admission path, not the explicit Realtime token list, and gets no additional
sample. This is a fixed illustrative set, not an exhaustive set of provider
refusals. Every example must use invented values.

## 8. Describe and token bias

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:55-110,462-480` and
`src/describe.rs:5-45,54-146`, `src/realtime.rs:9-18`.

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

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:111-119,131-138,389-458`,
`src/lib.rs:71-74`, `src/streams.rs:61-127`;
`cortexkit-role-media-conformance-0.2.7/src/checks/stream_realtime.rs`
(`stream_input_limits`, `stream_audio_crossing_frame`, `stream_oversize_final_splits`).

The split limit is an **encoded message budget of 3,145,728 bytes**, not a
character count on `text`. Include event type, segment, words/timings and JSON
overhead. Drop an over-budget partial. Split a final at word boundaries into
consecutive fitting segments, preserving text/words exactly. The kit explicitly
requires every emitted final to fit that byte budget and an oversized terminal
answer to be an application/json output object. Partials replace within a
segment, finals append; numbering starts at zero. Empty/whitespace finals close
their segment with empty words but do not enter the nonempty answer segments.

Per-request decoded audio is capped at 2,097,152 bytes; seq is reordered within
the eight-frame window from zero (entry 5). Cumulative decoded bytes count against the engine's
`max_input_bytes`; decoded PCM duration counts against `max_duration_ms`.
A frame crossing either cumulative limit is refused in its own audio reply,
is not transcribed and ends the open request with
`input_too_large {field: "audio", limit}` and prior finals. The contract adds no
fixed overall stream duration independent of those engine facts. A caller ends
with an ordinary audio request `{stream_id, seq, end: true}`; cancelling the
open request closes the stream. Restart drops open streams without an answer
and remembers their ids.

After acceptance a failure is a terminal RESPONSE with
`{"result":{"segments":[prior nonempty finals],"failure":failure}}`, no
`no_speech`; it is not a late ERROR discarding delivered finals. Failure has
`code`, `class`, `message`, optional `retry_after_ms` and code-specific `detail`.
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
Every started remote job, stream and dictation call writes one immutable record after stop;
unattached tokens and refused/unstarted work write none. Contract admission
keys (`stream:`/`call:` hashes) are not a prescribed usage-record-id format.

Voice-front calls always write the routed model's ended record, even with no
measurements, plus one companion record only for positive billed transcription
seconds (`media.usage.attempt`, :287-297). The realtime row's
`transcription_model` supplies the companion model, its price check and the
vendor session's input transcription model. Both records share the admission's
decision id and credential ref. `check_call_usage_records` (:268-289 of
`src/usage.rs`) validates distinct provider/model pairs, and the feed accepts an
empty ended record. Finish and recovery publish both records atomically with
the ended answer, retaining already reported spend across restart.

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

Stream `admission_started` observations also retry independently in the
background, with a stable event id and the same retry interval. They stop on
acknowledgement, `admission_valid_until_ms`, or acknowledged finish. Starts do
not survive restart because streams cannot resume; only their releases recover.

Detailed response reports become the six billed vendor-reply token roles.
Cached counts are subtracted only when their attribution is exact. Without
cached-kind details, a cached total can be split only when it is zero or one
input kind is zero or absent, forcing all cached tokens into the other kind.
Otherwise the report lacks usable input details and degrades the call's input
side to observed totals. A cached count exceeding its kind's input tokens is
also contradictory and degrades input rather than being clamped. Ambiguous
and contradictory cache diagnostics contain counts only. Allocating a mixed
cached total by kind would guess which prices apply.
Images and cached images are dropped with count-only diagnostics. Missing roles
stay absent; reported and derived zeroes are retained. Transcription events,
not units alone, select the companion record; token-typed transcription usage
is dropped, and zero seconds do not create a companion.

**Owner policy replacing the spec's billed totals fallback:** a missing detail
object degrades that side of the whole call, independently for input and output.
Detailed input reports are billed in four roles and detailed output in two
roles only while every report on that side has details. After degradation,
all billed roles on that side are removed and replaced with one observed
`vendor_reply` measurement under `input` or `output`, summing that side's total
from every report, including the detailed ones. If any report omitted that
total, the degraded side has no measurement at all: a partial sum would imply
complete usage. Totals are never reconstructed from details. The accumulated
totals, missing-total flags and degradation flags are durable across restart.
Vendor totals can contain audio and cached tokens, so applying text prices
would misprice the report. ASTRO permits only one measurement per (role, unit),
regardless of measure, so billed and observed versions of one role cannot
coexist. Totals-only and omitted-total diagnostics contain counts only.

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

| kind | provider | model | purpose |
| --- | --- | --- | --- |
| `stream_transcribe` | `openai` | `gpt-live-transcribe` | computer transcription stream |
| `realtime` | `openai` | `gpt-live-transcribe` | dictation token/call |
| `realtime` | `openai` | `gpt-live-1.2` | voice-front token/call |

The first two price against the same Fusiform row's `rate.input_audio.per_second`.
The voice-front row declares `rate.input_audio.per_second` and
`rate.input_video.per_second`, and names no transcription model. No compiled row
uses the `openai_realtime` voice front: `gpt-realtime-2.1` is not offered for
calls. That code path stays because the media conformance kit drives a voice
front over it with a test engine.
Realtime formats are informative call audio. Identity/duplicate checks use
`(kind, provider, model)`, so these are distinct engines. The token consumer
names are `colliculus.dictation_token` and `colliculus.voice_front_token`, both
kind `realtime`, with `callosum` as selector. Colliculus checks row purposes
itself because routing filters by kind, not purpose. The focused routing
test in `tests/contract_facts.rs` proves exact-kind filtering and accepts the
dual-kind declarations. `EngineRow::key` and `EngineKey` use
`(kind, provider, model)`, so both transcription paths coexist without collision.

## 12. Unattached admission validity and attach deadline

Sources: `cortexkit-role-media-0.1.10/CONTRACT.md:247-264,462-497`;
`cortexkit-role-routing-0.7.28/CONTRACT.md:1137-1144,1216-1232` and
`src/account.rs:309-335`;
`cortexkit-role-media-conformance-0.2.7/src/peers.rs:43-46,86-93`.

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

## 13. Gemini Live voice front

Sources: `cortexkit-role-media-0.2.1/CONTRACT.md` (Realtime) and
`cortexkit-role-routing-0.9.1/CONTRACT.md` (admission validity and renewal).
The following protocol-specific rules are for `gemini_live` only; the OpenAI
and dictation rules above are unchanged.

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

A matching repeat mints a fresh pass for the same interaction and reuses the
original admission, budget hold, quick-question fork and lane slot. Changing
agent, model or purpose is refused. The first `decision_id` still owns the hold
and usage. If a reply was lost to the caller but Colliculus knows the interaction
id, the repeat reuses it. If Colliculus itself lost the create reply and cannot
know the id, it ends the binding and refuses later requests with `call_id_reuse`
rather than risking a second paid interaction. A mint failure after a known
create does not require another create.

**Attach and pass bounds.** Before attach, matching repeats do not renew;
the bound is `admission_valid_until_ms`. `call_started` takes an authentic,
unexpired reference for the binding and requires `vendor_session_id` equal to
`interaction_id`. It turns the binding into the call record, sends started on
the original admission and renews once. After attach, the bound is
`lease_valid_until_ms`; matching repeats renew that admission once before mint
and persist the new pin. A failed renewal leaves the old bound in force; it
does not end the call on its own. Reports and tool calls never renew.

The answer's `expires_at_ms` is the exact millisecond minimum of issue time
plus `token_max_ttl_ms` and the current bound. Only Google's `expire_time`
rounds up to the next whole second; keep that vendor expiry for cleanup, so a
pass still usable during the fractional-second gap can be revoked. Do not start
minting at or after the exact bound (`admission_lapsed`). Pass expiry limits
connects, not an already open call. The kit's `gemini_live_ended_unchanged`
fixture gives the attach renewal a 500 ms lease and advances 501 ms to cross it.

**Live 1 pricing.** The budget hold and its extensions are priced from the
`google/gemini-live-1` row alone. Neither the voice-front pack nor usage needs
a companion transcription model or price row.

**Two models.** `google/gemini-live-1` and `google/gemini-live-duplex-1` share
everything in this section except what is named here. `LiveModel` in the
engines crate decides each difference. The model is fixed when the binding is
created; a repeat that names the other one is refused with field `model`.
Google takes nothing into a running Duplex call except tool results
(`media.realtime.say` names this case), so on Duplex:

- No `say` is ever sent. `voice_front.reply` stores the message in the
  binding's `replies`, in arrival order, under the hand-off it answers. A final
  answer removes that hand-off's progress notes the voice hasn't been given.
- The voice has the extra tool `check_replies`, without arguments. It is
  answered under the commit lock, so a message can't arrive and the call can't
  end meanwhile. It gives out held messages oldest first, whole, as many as fit
  into the 16,384 bytes of a tool result, and says when more is waiting. A single
  message is cut to fit. Then it states what is known about the requests: none
  passed on, all answered, or how many are answered, open or not confirmed as
  passed on. A message counts as given out once that is committed; an equal
  repeat of the `tool_call_id` returns the kept result. A check whose 15 seconds
  are already over gives nothing out, because the phone has answered the voice
  itself. Like `wait_for_user`, a check sends no `tool_call` watch event.
- The prompt and the `hand_off` result say that the person can ask for the
  answer, not that it will be read out.
- The messages' texts are cleared with the transcript's texts after the end.
  What the voice never fetched is in the agent's chat anyway.

An older build opens a store with `replies` and ignores them: they matter only
while the call runs, and a restart ends the call.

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
summed exactly in nanoseconds, the nine decimals a quantity can carry.

The model is offered only with all six rates priced. Its minute estimate counts
60 seconds of sound with the camera on, plus the token quantities in
`gemini_live::duplex_minute`.

**Relay.** `realtime.tool_call` and `realtime.call_report` are changes; token
remains a query and watch remains watch-delivered. The new relay operations
admit only the recorded principal of a `gemini_live` voice-front call; they
return `unknown_call` for a pending binding. `realtime.tool_call` replays by
`tool_call_id` and the original name and arguments, without extending the
first request's deadline. `realtime.call_report` (262,144 encoded bytes)
acknowledges `seq` and applies an unseen sequence once, even out of order.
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

**End and recovery.** An end while pending commits its reason and cleanup
duties, answers `ended` and writes no usage. An expiry-driven pending end keeps
refusing token repeats with `admission_lapsed`; other ends give `call_id_reuse`.
For attached calls, usage, the terminal answer and cleanup duties commit
together before the `ended` watch event. The pending and attached paths revoke
unexpired passes and release routing before ending the fork. A known interaction
has a separate cancel duty with a persisted retry-window anchor. Attached
teardown sends the transcript, ends the voice-front lease and purges stored
text when the transcript step finishes, regardless of its outcome. Restart
ends nonterminal bindings and calls in the module; for committed ends, it
resumes only outstanding duties without changing the answer or recording
usage again.

**Deletion.** `realtime_records` and `realtime_ended_calls` rows are deleted 30
days after the end. A record stays while it runs, while its clean-up mark is set
(finish report, spend hold, unexpired phone passes, conversation forks, a vendor
cancel still being retried, transcript, head-reader lease), while a stream's
release is unacknowledged, and while recovery would still write its usage entry.
An ended mark stays as long as its call's record. Rows that stay
are looked at again after an hour. The rows hold no spoken text by then: Gemini
lines are purged at teardown, and `openai_live` never stores any.

## WebSocket dependency preparation

Sources: `tokio-tungstenite-0.28.0/Cargo.toml:55-95`,
`src/tls.rs:70-134`; `reqwest-0.12.28/src/async_impl/client.rs:641-681`;
`cortexkit-tls-0.1.0/README.md`.

The engines crate uses `tokio-tungstenite` with defaults disabled and only
`connect` and `__rustls-tls` enabled, and reqwest with
`rustls-tls-manual-roots-no-provider`. Neither brings a certificate list, so a
plain `connect_async` to a `wss://` address, or a client built without TLS
settings, refuses every server. `colliculus-engines/src/tls.rs` supplies the
settings of every connection to a provider from `cortexkit-tls`: the built-in
webpki roots decide first, and the computer's own certificate list is asked only
when they don't know the issuer. The connection to the local daemon doesn't use
them. The HTTP upgrade request is caller-built through `IntoClientRequest` and
its mutable headers before `connect_async_tls_with_config`, which gets the
connector from `tls::websocket_connector`.
`colliculus-engines/tests/websocket.rs` verifies custom headers on a loopback
upgrade and a two-way message exchange, without contacting a vendor. The
dependency adds no production live-engine advertisement or SDK wire shim.
