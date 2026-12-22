# Realtime transcription and voice-session vendor facts

Documentation read: 2026-11-13.

This record distinguishes vendor-documented behavior, live-test facts and
implementation choices. Documentation is linked with each fact. **Live-test
facts** are attributed to recorded supplied ruling 3, live test 2026-11-13;
they are not documentation guarantees. **Not documented** means the cited
documentation does not establish the fact, not that the vendor cannot do it.
Configuration examples alone are not proof of token provenance.

**Binding decision:** recorded supplied ruling 3 accepts session-id equality
from the live test as the token-to-call proof, lifting the token/call stop.
Hold the mint's `session.id` in memory with the unattached token, then compare
it with `session.updated` on the call's server-side connection. A different id
closes only colliculus's connection: refuse `vendor_call_mismatch`, with no
hangup of a call that is not colliculus's. Nothing attaches on caller trust.

## OpenAI Realtime — `gpt-live-transcribe`

### 1. Binding a minted client secret to a phone call

**Documented shape; provenance not documented.** The client-secret response has
`expires_at`, `value` (the secret), and an effective `session` object. Its Realtime-session variant exposes
`session.id`, described as a unique session identifier. `session.created` also
exposes a session ID. However, the documentation does not promise that the ID
returned at mint equals the ID read over a later call's server-side connection,
or that equality would prove use of that particular client secret. The endpoint
explicitly permits one secret to create multiple sessions until it expires.

The WebRTC offer response's `Location` header gives a `call_id`; a server can
connect with `?call_id=...` to the same call's session. This locates the call but
does not connect it to a particular mint. Neither a caller-supplied call ID nor
matching model/configuration substitutes for that missing provenance. Do not
store the secret or use it as the binding value.

**Live-test facts:** the mint's `session.id` equalled the id of the WebRTC call
opened with that secret; a second call with the same secret was refused HTTP
401 `ephemeral_token_already_used`. An attach emitted no `session.created`,
but `session.updated` answered a no-op `session.update`. These observations,
including the difference from the documented multiple-session statement, are
from recorded supplied ruling 3, live test 2026-11-13.

**Campaign choice:** after checking the token reference, connect the
provider-key WebSocket with `?call_id=...` and send exactly
`{"type":"session.update","session":{"type":"realtime"}}`. The session-update
reference documents the update and acknowledgement, not these chosen no-op
bytes. Compare the returned `session.updated.session.id` with the held mint id.
Equality confirms binding; a different id closes only this connection and
refuses `vendor_call_mismatch`, with no hangup. While the token is unattached,
the held id is never persisted; after restart an unattached reference has no
proof and cannot attach.

Sources: <https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.created>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#session.update>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated>;
<https://developers.openai.com/api/docs/guides/realtime-server-controls>.

### 2. Transcription configuration and setup acknowledgement

Both phone dictation and computer streams use a **realtime session that only
transcribes**, selected by recorded supplied ruling 3 item 3 and owner ruling
8. The session body is exactly:

```json
{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}}
```

The computer opens `realtime?model=gpt-realtime-2.1` and sends this body as
`session` in a `session.update` event. It appends base64 24 kHz PCM with
`input_audio_buffer.append`. Server VAD commits the buffer at pauses; no
mid-stream client commit is sent. At end send one commit only if audio was
appended since the last `input_audio_buffer.committed`, never an empty commit
(item 9). Incremental text is
`conversation.item.input_audio_transcription.delta`; final text is
`conversation.item.input_audio_transcription.completed`. Completion order across
turns is not guaranteed: match `item_id`, not arrival order.

`session.created` is the initial session event; after `session.update`,
`session.updated` acknowledges the effective configuration unless the update
errors. The initial event alone does not acknowledge the later update.

For a phone, `POST /v1/realtime/client_secrets` carries that same `session`
body plus `expires_after: {anchor: "created_at", seconds: 60}`. The WebRTC
route accepts realtime sessions only, not transcription sessions (recorded
supplied ruling 3). The routed engine remains `openai/gpt-live-transcribe`,
kind `realtime`; `gpt-realtime-2.1` is the session model, not another engine row.
In the live test (recorded supplied ruling 3, live test 2026-11-13), this
session delivered 174 transcription deltas and 15 completed items over 75 s of
speech. Audio went over WebRTC, and the events were read on the server-side
`?call_id=` WebSocket. Owner ruling 8 applies the same session to computer
dictation, whose audio goes over the WebSocket instead; that transport was not
part of the live test.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#session.update>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.created>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create>.

### 3. Server-side audio-activity frames for a phone call

The documented `conversation.item.input_audio_transcription.delta` and
`conversation.item.input_audio_transcription.completed` frames identify
transcribed audio and are audio-activity evidence when received.
`input_audio_buffer.speech_started` and
`input_audio_buffer.speech_stopped` are specifically server-VAD events,
produced by the realtime session's `server_vad` setting in item 2. Both pairs
and transcription deltas/completions count as activity. The campaign restarts
its 60-second silence clock on them and pauses the clock between a speech
start and stop, without a separate speech-duration cap. The documentation
does not promise an interval between deltas. Session/configuration frames
are not evidence of audio activity. The live session's incremental delivery
is recorded supplied ruling 3, live test 2026-11-13, not a cadence guarantee.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.speech_started>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.speech_stopped>.

### 4. Hangup and an already-ended call

`POST https://api.openai.com/v1/realtime/calls/{call_id}/hangup` ends an active
SIP or WebRTC Realtime call. A WebRTC call's ID comes from the call-creation
response's `Location` header. The hangup reference does **not document** a
success status/body or the answer when the call has already ended. It therefore
does not establish a replay-safe already-ended success response. Do not invent
an HTTP status to make cleanup idempotent. This is an additional missing fact
for the call cleanup/recovery implementation, independently of item 1.

Sources: <https://developers.openai.com/api/reference/resources/realtime/subresources/calls/methods/hangup>;
<https://developers.openai.com/api/docs/guides/realtime-server-controls>.

### 5. Usage frames, aggregation and billing units

`conversation.item.input_audio_transcription.completed.usage` reports usage for
the transcription identified by `item_id` and `content_index`, not a running
session total. The schema describes token input as billed "for this request"
and the duration variant as the duration of the input audio in seconds. Sum
distinct completed transcription items, rather than taking the last item's
usage as a session total. The duration shape is
`{type: "duration", seconds: number}`; the other documented variant is
`{type: "tokens", input_tokens, output_tokens, total_tokens,
input_token_details?: {audio_tokens?, text_tokens?}}`. Transcription usage is
billed by the automatic speech recognition (ASR) model, not the conversational
Realtime model.

The `gpt-live-transcribe` model pricing section is **Realtime audio duration**,
listed at $0.017 per minute. This model is duration-billed; use the vendor's
reported `usage.seconds` as `input_audio` / `second`, not an audio-token estimate
or elapsed connection time. The minute price is a rate presentation, not a
reason to discard the reported seconds.

`conversation.item.input_audio_transcription.failed` has an error, `item_id` and
`content_index`, but no documented usage field. A failure closes transcription
without supplying a measurement; absence of usage is not zero usage.

**Live-test fact:** this transcription-only realtime session billed only
`gpt-live-transcribe` seconds, with no `gpt-realtime-2.1` billing, as checked
against OpenAI's usage and costs APIs (recorded supplied ruling 3, live test
2026-11-13). Sum completed `usage.seconds` as billed `input_audio` / `second`
from `vendor_reply` against the routed transcription engine, on both streams
and calls. Attached time is never a substitute for vendor usage.

`response.done` optionally carries `response.usage` with token fields
`total_tokens`, `input_tokens`, `output_tokens`,
`input_token_details: {audio_tokens?, text_tokens?, image_tokens?,
cached_tokens?, cached_tokens_details?: {audio_tokens?, text_tokens?, image_tokens?}}`
and `output_token_details: {audio_tokens?, text_tokens?}`. These integer
fields are optional. Cached tokens are a subset of input tokens, not an
additional input total. With `create_response: false` no response usage is
expected. If it arrives, record vendor-named roles/units as unpriced
`Observed` measurements from `VendorReply`, never `Billed` and never priced
at the transcription model's duration rate. The same applies to any other
unpriced usage; a missing measurement remains absent, not zero.

Sources: <https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#response.done>;
<https://platform.openai.com/docs/models/gpt-live-transcribe>.

### 6. Engine-row facts

- **PCM:** 16-bit signed, mono, little-endian, 24 kHz. The current session
  example uses `audio.input.format: {type: "audio/pcm", rate: 24000}`; the
  dedicated transcription-session reference calls the corresponding format
  `pcm16` and also lists `g711_ulaw` and `g711_alaw`.
- **Languages:** this model uses plural `languages`, not singular `language`
  and not both. The guide documents ISO 639-1 codes, selected ISO 639-3 codes,
  and regional Chinese codes such as `zh-cn`, `zh-tw`, and `zh-hk`; malformed or
  unsupported codes are rejected. An exhaustive model-specific supported-code
  list is **not documented** in that guide. `gpt-live-transcribe` does not return
  detected-language predictions in completion events.
- **Input/session limits:** each `input_audio_buffer.append` allows up to
  **15 MiB** according to the event reference (the conversations guide calls
  this 15 MB). A total session input-audio byte allowance is **not documented**
  in these sources. See item 8 for the generic session duration limit.
- **Bias:** transcription `prompt` supplies contextual guidance and `keywords`
  hints literal terms. Keywords must be a single line without `<`, `>`, CR or
  LF. The guide says an overlength prompt is rejected but gives **no numeric
  prompt/keyword bias limit**. A supported feature is not a documented row
  limit: colliculus requires a documented numeric vendor limit before an engine
  can declare `bias_limit` or accept bias.
- **WebSocket authentication:** the server sends the project API key in
  `Authorization: Bearer ...`, not in the URL. The transcription guide points
  to the WebSocket authentication guide; the sideband WebSocket uses the same
  header. Do not use the newer GPT-Live `/v1/live/sessions` protocol as this
  model's transcription wire protocol.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/transcription_sessions/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.append>;
<https://developers.openai.com/api/docs/guides/realtime-conversations>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/docs/guides/realtime-server-controls>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>.

### 7. Endpoint hosts, paths and catalog-prefix relationship

All the documented Realtime endpoints below use `api.openai.com`. Relative to
the default catalog API base `https://api.openai.com/v1`, each path is **under
`/v1`**: append the suffix shown, retaining the base's path prefix and host/port. Map
HTTPS to WSS for a WebSocket. Query parameters are separate from the path.

| Purpose | Method / scheme | Vendor path and query | Suffix below `/v1` |
| --- | --- | --- | --- |
| Computer transcription | WebSocket / WSS | `/v1/realtime?model=gpt-realtime-2.1` | `realtime?model=gpt-realtime-2.1` |
| Client-secret mint | POST / HTTPS | `/v1/realtime/client_secrets` | `realtime/client_secrets` |
| WebRTC SDP offer | POST / HTTPS | `/v1/realtime/calls` | `realtime/calls` |
| WebRTC server-side connection | WebSocket / WSS | `/v1/realtime?call_id={call_id}` | `realtime?call_id={call_id}` |
| Hangup | POST / HTTPS | `/v1/realtime/calls/{call_id}/hangup` | `realtime/calls/{call_id}/hangup` |
| Dedicated transcription-session mint (distinct API) | POST / HTTPS | `/v1/realtime/transcription_sessions` | `realtime/transcription_sessions` |

The WebRTC offer with an ephemeral credential uses raw SDP,
`Content-Type: application/sdp`, and `Authorization: Bearer ...`; its answer
exposes the call locator in `Location`. The general client-secret endpoint can
mint item 2's realtime session configuration and accepts
`expires_after: {anchor: "created_at", seconds: 60}`. Its documented range is
10–7,200 seconds and default is 600 seconds. Expiry prevents new sessions, not
continuation of an existing session; the docs say the secret can create multiple
sessions before expiry, whereas the live test's second call was refused as
item 1 records. The distinct `transcription_sessions` mint documents one-minute
ephemeral credentials, but must not silently replace the specified
`client_secrets` API or be treated as evidence of token-to-call binding.

The server-controls guide also describes GPT-Live
`/v1/live/sessions/{session_id}/attach`. That is a different API, not an
alternative path for a Realtime WebRTC call or this transcription model.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/transcription_sessions/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/calls>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/docs/guides/realtime-server-controls>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/calls/methods/hangup>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>.

### 8. Maximum duration and idle limits

The Realtime conversations guide states a **60-minute maximum Realtime session
duration**. This is a generic Realtime statement, not a separate
`gpt-live-transcribe` model-specific duration guarantee. A distinct maximum or
idle timeout for item 2's transcription-only realtime session is **not documented** in
the transcription guide, model page or dedicated session reference. Do not
confuse the client-secret mint's expiry with the lifetime of a started session,
or a configurable server-VAD idle timeout with the campaign's own 60-second
silence rule. Both phone and computer use item 2's server-VAD realtime session.

Sources: <https://developers.openai.com/api/docs/guides/realtime-conversations>;
<https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/transcription_sessions/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create>.

### 9. Owed transcription items and stream end

- **Server VAD:** item 2's session commits at pauses with
  `input_audio_buffer.committed`; this can open an owed item while the stream
  remains open. Do not send mid-stream client commits.
- **End message:** only if audio was appended since the last
  `input_audio_buffer.committed`, send
  `{type: "input_audio_buffer.commit"}`. Appends alone receive no confirmation.
  A commit creates a user message item, clears the audio buffer, and triggers
  transcription without creating a model response.
- **Opening frame/item:** `input_audio_buffer.committed.item_id` identifies the
  newly committed user message whose transcription is owed. The reference also
  documents `conversation.item.created` for that item. A successful end commit
  can therefore open a new owed item in addition to items already open when the
  caller ends the stream.
- **Closing with usage:**
  `conversation.item.input_audio_transcription.completed` for the matching
  `item_id`/`content_index` carries the final transcript and `usage`.
- **Closing without usage:**
  `conversation.item.input_audio_transcription.failed` for that item/content
  carries an error and no documented usage. Deltas and generic conversation or
  response completion frames are not transcription completion.
- **Server error:** `{"type":"error","event_id":string,"error":{...}}`
  has required `error.type` and `error.message`; `error.code`, `error.param`
  and `error.event_id` are optional strings or null. The nested event id names
  the client event that caused the error, if any. Do not assume a code exists
  or persist the vendor's message. In the campaign an error ends its current
  wait immediately; it is not a reason to wait for an acknowledgement that
  will never arrive. An error after an end commit but before its `committed`
  opens no new owed item; only previously owed items remain. A setup error
  refuses `vendor_refused`; an error on an open stream after setup or after
  the end commit's `committed` fails `vendor_refused`, preserving prior finals.
  Attach errors leave binding unconfirmed (`vendor_call_mismatch`). Carry
  `error.code`, when present, as `provider_code`, never the message.
- **No pending audio:** the commit reference explicitly says an empty input
  buffer produces an error. An exact error code/payload is **not documented**
  there. Send no empty commit and wait for no newly created item; existing owed
  items still have to close.
- **Minimum pending audio and refusal below it:** a numeric minimum and a
  specific below-minimum error code/message are **not documented** in the commit
  reference or transcription guide. In particular, these sources do not pin a
  100 ms minimum or an `input_audio_buffer_commit_empty` error code. Do not build
  fixtures from an assumed error string. The documented empty-buffer error is
  not a documented answer for every nonempty but short buffer.
- **Phone call:** for the same realtime session configuration, committed audio
  items use the same item-correlated completed/failed events. Server-VAD speech
  events show activity, not an alternative item-opening rule. No additional
  phone-specific transcription/usage closing frame is documented in these
  event definitions.

Sources: <https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.append>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.commit>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#error>;
<https://developers.openai.com/api/docs/guides/realtime-transcription>.

## OpenAI voice sessions — `gpt-realtime-2.1`

This section applies only to `voice_front`. Dictation retains the preceding
section's exact mint body, terminal-error behavior and observed response usage.
Fixtures live in `openai/realtime/tests/voice.rs`, with a source URL beside each
wire shape. They are local HTTP/WebSocket fakes, not evidence from a live voice
session. Production does not offer this model for calls: no compiled row declares
it. The voice-front code for it stays because the media conformance kit drives it
with a test engine. Dictation still uses it as its session model.

### 1. Mint configuration and the nested transcription ambiguity

The [client-secret create schema](https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create)
accepts a `session` of type `RealtimeSessionCreateRequest`, whose discriminator
is `type: "realtime"`. Its nested input-transcription model enum includes
`gpt-live-transcribe`. The voice fixture uses `model: "gpt-realtime-2.1"`,
`audio.input.transcription.model: "gpt-live-transcribe"`,
`audio.input.noise_reduction: {type: "near_field"}`,
`audio.input.turn_detection: {type: "semantic_vad", eagerness: "low"}`,
`audio.output.voice`, `instructions`, function `tools` and `tool_choice: "auto"`.
The [voice activity detection guide](https://developers.openai.com/api/docs/guides/realtime-vad)
documents low eagerness as waiting longest (up to 8 s) before ending the
person's turn, and near-field noise reduction suits a handset held at the ear.
Semantic VAD's `create_response` and `interrupt_response` default to true; the
voice session does not override them. The dictation session keeps server VAD
and its pinned bytes. The supplied voice/instructions/tools belong to the
module, not a second set of engine defaults. The fixture supplies `marin`.

**Accepted documentation ambiguity:** the specialized
[transcription guide](https://developers.openai.com/api/docs/guides/realtime-transcription)
describes `gpt-live-transcribe` in `type: "transcription"` without VAD, while
the [model page](https://developers.openai.com/api/docs/models/gpt-live-transcribe)
lists the main Realtime endpoint as unsupported and the transcription endpoint
as supported. These do not clearly reconcile with the client-secret schema's
nested ASR field. Owner policy accepts that schema plus the live WebRTC
observation already recorded in the dictation section: the same nested field
worked with `create_response: false`. That observation does not prove it works
in a responding voice session. The final voice smoke **must confirm nested
`gpt-live-transcribe` transcription and duration usage in a responding session**
before enabling `voice_front` in production.

The [session-update schema](https://developers.openai.com/api/reference/resources/realtime/client-events#session.update)
documents the function tools' `name`, `description`, `parameters` JSON schema
and `type: "function"`. The boundary accepts typed `SessionConfig::VoiceFront`
with those fields; it does not decide the persona template or tool behavior.
Client-secret lifetime remains clamped to 10–60 seconds by the caller and
checked by the engine. A started session is not bounded by secret expiry.

The [WebRTC media guide](https://platform.openai.com/docs/guides/realtime-webrtc#handle-media-and-events)
says: “WebRTC negotiates the audio format through SDP, so omit `audio.format`
from session configuration.” Both input/output format fields are optional in
the [Realtime schema](https://developers.openai.com/api/reference/resources/realtime).
The voice body omits both; WebSocket PCM format examples are not imposed on
the phone's media track.

### 2. Binding, session updates and server-side tools

The [client-event reference](https://developers.openai.com/api/reference/resources/realtime/client-events#session.update)
says: “Only the fields that are present in the `session.update` are updated.”
An empty string clears instructions, and an empty array clears tools. Thus the
existing binding update `session: {type: "realtime"}` omits, rather than clears,
both. Voice binding adds its own client `event_id`; dictation's no-op bytes stay
unchanged. Every error during binding still refuses attach, regardless of id.
The preceding live observation, not a new vendor provenance guarantee, remains
the reason that a matching session id proves binding for this module.

The same reference allows updates at any time except changing the model; voice
can change only before audio output. Successful updates yield
[`session.updated`](https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated),
containing the effective configuration; an error is not an acknowledgement.
The voice-front runtime does not rewrite instructions during a call: they open
the model's cached prefix, so a rewrite would re-bill the whole call uncached.
New context goes on the tail instead, as one system-role
[`conversation.item.create`](https://developers.openai.com/api/reference/resources/realtime/client-events#conversation.item.create)
message per update, whose content is `input_text` only. The runtime correlates
a rejected item with the client event id it sent.

The [server-controls WebRTC guide](https://developers.openai.com/api/docs/guides/realtime-server-controls#with-webrtc)
uses the call id in `wss://api.openai.com/v1/realtime?call_id=...` and says the
server can “listen for events and configure the session” as with a typical
Realtime WebSocket, adding tools and server business logic. Combined with the
[function-calling guide](https://developers.openai.com/api/docs/guides/realtime-conversations#function-calling),
this supports the server-side function loop. The two documented call shapes are
[`response.function_call_arguments.done`](https://developers.openai.com/api/reference/resources/realtime/server-events#response.function_call_arguments.done)
and function-call output items on
[`response.done`](https://developers.openai.com/api/reference/resources/realtime/server-events#response.done).
Both expose `call_id`, `name` and JSON-encoded `arguments`; dispatch deduplicates
the call id. The engine deliberately preserves malformed JSON argument text.
Outputs are sent as
[`conversation.item.create`](https://developers.openai.com/api/reference/resources/realtime/client-events#conversation.item.create)
with a `function_call_output` item, followed by
[`response.create`](https://developers.openai.com/api/reference/resources/realtime/client-events#response.create)
only once that response's `response.done` arrived, every function output was
sent, and no response is active. Each write gets its own event id,
including instruction updates. Writes are independently bounded and cancelled
when the receiving session is dropped, so receiving never awaits a write lock.

### 3. Transcripts and front speech

[`response.output_audio_transcript.done`](https://developers.openai.com/api/reference/resources/realtime/server-events#response.output_audio_transcript.done)
supplies the front's transcript, including on interrupted/incomplete/cancelled
responses. It is not evidence that playback has finished. WebRTC/SIP-only
[`output_audio_buffer.started`](https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.started)
marks the server beginning to stream audio;
[`output_audio_buffer.stopped`](https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.stopped)
marks the drained buffer after response completion;
[`output_audio_buffer.cleared`](https://developers.openai.com/api/reference/resources/realtime/server-events#output_audio_buffer.cleared)
marks interrupted/manually cleared audio. Both latter events stop front speech
activity. They describe server streaming, not proof a person heard the audio.

**Accepted documentation ambiguity:** generic sideband event reception does not
individually guarantee that these WebRTC-only events reach the server-side
WebSocket. Owner policy parses them when seen, but never requires them. The final
voice smoke **must confirm output-buffer event visibility on the server-side
connection** before enabling `voice_front` in production.

The person's words remain item-correlated
[`conversation.item.input_audio_transcription.completed`](https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed)
and [failed](https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed)
events. Completion carries final `transcript` and optional token or duration
usage; the duration variant is `{type: "duration", seconds: number}` for that
transcription, not elapsed call time. Failure has no documented usage. The
boundary emits distinct input/front transcripts and transcription-usage updates
before item closure, preserving existing dictation usage rules.

### 4. Raw response usage; no totals-only estimation

The [response.done schema](https://developers.openai.com/api/reference/resources/realtime/server-events#response.done)
defines `input_tokens` as “including text and audio tokens” and `output_tokens`
as “including text and audio tokens”. Its input-details description says cached
tokens “are counted as a subset of input tokens”, so input includes cached and
uncached tokens. Both `input_token_details` and `output_token_details` are
optional. Nothing conditions their omission on absence of audio/cache usage.
Consequently totals-only reports cannot safely be assigned to text roles.

Owner policy: `ResponseDone` exposes raw `TokenUsage`, preserving totals and
whatever detail objects are present, all optional, with no role assignment,
subtraction, cache clamping or estimate. Quantities are exact integer strings;
absent fields stay absent, reported zero stays zero. A report with any totals
but a missing input or output detail object has `totals_without_details: true`
and logs `count: 1` only. No response id, spoken text or token totals are logged
by that diagnostic. The policy for turning these ambiguous reports into usage
records remains unresolved; this boundary does not resolve it.
Dictation still uses its original `Observed` response measurements.

### 5. Errors and session length: documented envelope, owner policy

The [error reference](https://developers.openai.com/api/reference/resources/realtime/server-events#error)
says “Most errors are recoverable and the session will stay open”, not every
error. The top-level `event_id` identifies the server event; optional nested
`error.event_id` identifies the client event that caused it, “if applicable”.
The [response.create reference](https://developers.openai.com/api/reference/resources/realtime/client-events#response.create)
allows only one response to write to the default conversation at a time; it does
not pin a rejection code/payload for a second one. Fixtures use the generic
documented error envelope, not an invented active-response error code.

**Owner policy, not a vendor recovery guarantee:** after voice binding, an error
event never ends the call by itself and is never assumed recovered. Log only its
type, code and nested event id, never its message or parameter. The runtime
marks a colliculus-originated event's tool call failed/answered once. Other end
paths remain: socket close, failed bounded write, silence timeout, phone end or
the session limit. Dictation and unconfirmed attach keep their terminal-error
rules. This policy replaces the earlier voice rule that an uncorrelated error
ends the call.

The [WebRTC error example](https://developers.openai.com/api/docs/guides/realtime-conversations#error-handling)
shows a data-channel event causing a correlated error, but the
[sideband guide](https://developers.openai.com/api/docs/guides/realtime-server-controls#with-webrtc)
does not guarantee that error is copied to the server-side connection. Owner
policy parses any error seen there without relying on reflection of phone
events, or treating absence of an error as success.

The [conversations guide](https://developers.openai.com/api/docs/guides/realtime-conversations)
states: “The maximum duration of a Realtime session is **60 minutes**.” This is
the generic session limit, not the token lifetime or a separate nested-ASR limit.

### 6. Operator live-smoke checklist

This checklist needs a build that offers `gpt-realtime-2.1` for calls. The
compiled rows do not.

Only the phone opens voice-front calls. An operator using a Direct client
(a daemon connection without a module launch identity) is not the phone's
context-reader identity and cannot reliably mint its token, watch its call, or
query sends made as colliculus. Do not borrow module credentials, weaken the
principal checks, or treat a Direct-client refusal as a vendor failure. The
automated assembly tests use fake peers; they do not replace this live check.

Before the first voice-front rollout, give Astrocyte the generated
`samples/astrocyte-voice-call-v1/` request, exact served usage page and
SHA256SUMS digest. Obtain its confirmation that both records are understood.
Then, with the candidate placed for an operator-supervised phone check:

1. The person calls an agent with a real head on a runner declaring
   `fork_answer`. Note the exact `call_id` and attested phone principal without
   recording a key or token. The person makes one `ask`, then one `hand_off`,
   and ends the call. The phone verifies one `tool_call` watch event for each,
   carrying `tool: "ask"` and `tool: "hand_off"`, and the `ended` event.
2. The operator reads colliculus's existing SQLite store in read-only mode.
   Decode `usage_entries.bytes` for that principal and call id. Require exactly
   two distinct `ended` records sharing the call and decision: `gpt-realtime-2.1`
   with token roles actually reported, including `input_audio` and
   `output_audio`, and `gpt-live-transcribe` with billed `input_audio` seconds.
   For detailed response usage, check all six token roles, including
   `cached_input_audio` when reported. Do not infer missing usage from call
   duration or require a positive cached count on a cache miss.
3. Wait for the configured Astrocyte reader's `usage.ack` watermark in
   `usage_watermark.through_seq` (row `id = 1`) to reach the higher of the two entry sequence
   numbers. Do not call `usage.ack` as the operator. Send both record ids, model
   names and measurements to Astrocyte's owner for a priced-entry confirmation
   from its own ledger; ingestion acknowledgement alone does not prove pricing.
4. Derive the first hand-off id with media's
   `hand_off_send_id(call_id, principal, 1)`. Remove its final `-1` to obtain
   the shared prefix, and append `-end` for the transcript id. The head checks
   the target session's chat for the framed person's hand-off and the end
   transcript under those ids (or their single `-r2` retry ids). Runner
   `send.status` is caller-scoped: an operator must not query colliculus's
   sends as another identity. Confirm delivery or accepted pending delivery
   with the runner owner when the chat has not shown the message yet.
5. Confirm the documentation ambiguities against the real responding session:
   nested `audio.input.transcription.model: "gpt-live-transcribe"` works and
   produces duration usage; server-side WebRTC output-buffer speech events are
   visible; and `session.updated` echoes the effective instructions after an
   update. Record only event types, counts and a boolean echo comparison, never
   spoken text, instructions, questions, answers, audio or credentials.

Keep the record ids, derived send ids, acknowledgement and each owner's
confirmation in the operator's private verification record. None of these
manual observations is claimed by a passing local fake or by the sample hashes.

## Gemini Live Transcription — `gemini-3.5-transcribe-live`

**Outside this campaign.** Recorded supplied ruling 3 item 5 removes Gemini
Live computer dictation: the documented API key travels in a URL and usage
aggregation is not specified. The historical facts below authorize no row,
declaration, fixture, kit expectation, sample or smoke run in this campaign.

### 1. Token-to-phone-call binding

A phone WebRTC call, server-side call attachment and a mint-to-call provenance
value for this transcription model are **not documented** in the Live
Transcription guide or Live API reference. This engine's documented transport
is a Live API WebSocket for a computer stream, not the OpenAI phone-call API.
Gemini's separate ephemeral-token documentation describes setup constraints and
session-use limits, not a value proving a WebRTC call used a particular mint.
It does not document a Gemini value proving a phone call used a particular mint.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live>;
<https://ai.google.dev/gemini-api/docs/ephemeral-tokens>.

### 2. Transcription configuration and setup acknowledgement

The model-specific raw-WebSocket setup is:

```json
{
  "setup": {
    "model": "models/gemini-3.5-transcribe-live",
    "generationConfig": {"responseModalities": ["TEXT"]},
    "inputAudioTranscription": {"languageCodes": []}
  }
}
```

The guide describes a dedicated speech-to-text pipeline, not a conversational
Live Agent. An empty `languageCodes` array enables automatic language
identification. With `realtimeInputConfig` omitted, automatic activity detection
is enabled; the server detects speech starts/stops. Wait for `setupComplete`
before sending audio. The acknowledgement's schema has no fields (an empty
object follows from that schema; the reference does not print a literal JSON
acknowledgement example).

Audio goes in `realtimeInput.audio` with `mimeType: "audio/pcm;rate=16000"` and
base64 `data`. Interim hypotheses are
`serverContent.interimInputTranscription.text`; finals are
`serverContent.inputTranscription.text`. These are different fields, not an
`isFinal` flag. A final arrives when speech pauses or the turn is finalized;
`audioStreamEnd` can explicitly prompt finalization. Input transcription is
independent of other server messages, with no guaranteed ordering. A phone
configuration for this engine is **not documented** in these sources.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live#BidiGenerateContentSetup>;
<https://ai.google.dev/api/live#BidiGenerateContentServerMessage>;
<https://ai.google.dev/api/live#BidiGenerateContentServerContent>.

### 3. Audio-activity frames on a phone call

Phone-call sideband transport and phone-specific audio-activity frames are
**not documented** for this engine. For the WebSocket stream, the model-specific
interim/final input transcription fields in item 2 show transcribed audio. The
general Live reference also defines `voiceActivity` signals, but that is not
documentation of an OpenAI-style server-side phone connection for this model.
Do not fabricate phone activity fixtures from the general Live Agent protocol.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live#BidiGenerateContentServerContent>;
<https://ai.google.dev/api/live#VoiceActivity>.

### 4. Phone hangup and an already-ended call

A phone hangup endpoint, its successful reply and its already-ended reply are
**not documented** for this engine in the model-specific guide or Live API
reference. Ending/flushing a WebSocket audio input stream is not a phone hangup.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live>.

### 5. Usage frames, aggregation and billing units

Usage is top-level `usageMetadata` on a server message, not inside the final
transcript. The reference defines `promptTokenCount`, `responseTokenCount`,
`totalTokenCount`, `cachedContentTokenCount`, `thoughtsTokenCount`, and
modality-detail arrays such as `promptTokensDetails` and
`responseTokensDetails`. Detail entries contain `modality` and `tokenCount`.
The counters are tokens; audio-prompt and text-prompt tokens are distinct input
modalities, and thinking-token usage is separately identified.

The model's paid-tier pricing table is **per million tokens**: input audio
$3.50 / million tokens and output text $21.00 / million tokens, with output
explicitly **including thinking tokens**. Its per-minute figures are estimates
based on token assumptions, not duration billing. Audio prompt quantities are
`input_audio` / `token`, text prompt quantities are `input` / `token`, and output
(including thinking) is `output` / `token`. The schema describes
`responseTokenCount` as the total across generated candidates and
`thoughtsTokenCount` separately, but does not explicitly establish their
inclusion relationship for this transcription stream. Do not invent an
arithmetic rule that could omit or double-count thinking tokens. A separate
input-text price for this live transcription model is **not documented** in that
pricing table.
That omission is not a zero price or evidence that a requested catalog text
input rate exists.

**Not documented:** whether successive Live Transcription usage reports are
per item, per turn, or cumulative session totals. The reference describes
response/generation-request usage, but does not specify Live-session aggregation
semantics. It also does not guarantee a usage frame for each final transcription
or state that usage closes that item. Do not choose "sum" or "last" by analogy
with the batch API. The engine implementation stops until aggregation semantics
are documented, independently of the item-lifecycle stop in item 9.

Sources: <https://ai.google.dev/api/live#BidiGenerateContentServerMessage>;
<https://ai.google.dev/api/live#UsageMetadata>;
<https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/gemini-api/docs/pricing#gemini-3.5-transcribe-live>.

### 6. Engine-row facts

- **PCM:** raw 16-bit, mono, little-endian PCM at **16 kHz**;
  `audio/pcm;rate=16000`. The guide recommends small chunks (100 ms /
  1,024–2,048 frames). This is chunking advice, not a minimum endable buffer.
- **Languages:** BCP-47 `languageCodes`; omission or `[]` selects automatic
  identification, including multilingual speech and code-switching. The guide's
  supported-language table lists these codes (its duplicate `en-IN` is shown
  once here):

  `af-ZA`, `am-ET`, `ar-EG`, `hy-AM`, `as-IN`, `az-AZ`, `be-BY`, `bn-BD`,
  `bn-IN`, `bs-BA`, `bg-BG`, `rup-BG`, `my-MM`, `yue-Hant-HK`, `ca-ES`, `ceb`,
  `km-KH`, `hr-HR`, `cs-CZ`, `da-DK`, `nl-NL`, `en-GB`, `en-IN`, `en-US`,
  `et-EE`, `fa-IR`, `fil-PH`, `fi-FI`, `fr-FR`, `gl-ES`, `ka-GE`, `de-DE`,
  `el-GR`, `gu-IN`, `ha-NG`, `he-IL`, `hi-IN`, `hu-HU`, `is-IS`, `id-ID`,
  `it-IT`, `ja-JP`, `jv-ID`, `kea-CV`, `kn-IN`, `kk-KZ`, `ko-KR`, `ky-KG`,
  `lv-LV`, `ln-CD`, `lt-LT`, `mk-MK`, `ms-MY`, `ml-IN`, `mt-MT`, `cmn-Hans-CN`,
  `mr-IN`, `mn-MN`, `ne-NP`, `nb-NO`, `or-IN`, `pl-PL`, `pt-BR`, `pt-PT`,
  `pa-IN`, `pa-Guru-IN`, `ro-RO`, `ru-RU`, `sr-RS`, `sd-Arab-IN`, `sk-SK`,
  `sl-SI`, `es-419`, `es-US`, `sw-KE`, `sv-SE`, `tg-TJ`, `te-IN`, `th-TH`,
  `tr-TR`, `uk-UA`, `uz-UZ`, `vi-VN`.
- **Bias:** `inputAudioTranscription.customVocabulary` supports at most
  **1,000 phrases/terms**. The guide recommends up to 100 for best results;
  that recommendation is not the hard limit. This is a documented numeric
  limit suitable for a row's `bias_limit`.
- **Session/input limits:** up to **10 minutes** continuous streaming. Word-level
  timestamps and speaker diarization are unsupported; timestamps are
  utterance-level. A total input-byte allowance is **not documented** in these
  sources, nor is a model-specific input-token cap. See item 8 for duration/idle
  distinctions.
- **WebSocket API-key transport:** the raw quickstart and WebSocket
  authentication guide document the API key in the `key` query parameter.
  Direct API-key authentication in a WebSocket HTTP header is **not
  documented** there. The `x-goog-api-key` header shown for a REST
  ephemeral-token POST is not evidence that the raw WebSocket accepts it.
  The ephemeral-token guide separately documents `Authorization: Token ...`
  for an ephemeral credential, not `x-goog-api-key` for the project API key.
  Because the documented direct API-key WebSocket method puts the key in a
  URL, the engine implementation **stops**: colliculus forbids project keys in
  URLs, and must not guess an undocumented header workaround.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live#AudioTranscriptionConfig>;
<https://ai.google.dev/gemini-api/docs/live-api/get-started-websocket>;
<https://ai.google.dev/gemini-api/docs/ephemeral-tokens>.

### 7. Endpoint host, path and catalog-prefix relationship

The raw-WebSocket guide documents host `generativelanguage.googleapis.com` and
the path
`/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent`
over WSS. The API version is embedded in that service name. Authentication is a
separate query parameter as described in item 6; it is not part of the path.

This path is **not under `/v1beta`**, the path prefix of the default catalog API
base `https://generativelanguage.googleapis.com/v1beta`. Preserve the base host/port
and map HTTPS to WSS, but replace its path with the documented `/ws/...` path
rather than appending it below `/v1beta`. It is not a
`/{model}:generateContent` endpoint; the model is in the setup message. This
documents the URL shape, not permission to use query-string credentials.

A phone offer, attach or hangup endpoint for this transcription model is **not
documented** in these sources. The model-specific ephemeral-token example uses
`POST https://generativelanguage.googleapis.com/v1beta/auth_tokens`, with
`x-goog-api-key` in an HTTP header. Its path **is under `/v1beta`** (append
`auth_tokens` to that base URL). It is a different credential flow, not an
authorized workaround for the stream API-key stop.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/gemini-api/docs/live-api/get-started-websocket>;
<https://ai.google.dev/gemini-api/docs/ephemeral-tokens>.

### 8. Maximum duration and idle limits

The model-specific guide documents **up to 10 minutes of continuous streaming**.
A distinct idle timeout is **not documented** there. Do not substitute the
general conversational Live guide's durations or ephemeral-token expiry for
this transcription-model limit. The generic `goAway` server message warns of
connection termination but does not establish a different model-specific idle
limit.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live#GoAway>;
<https://ai.google.dev/gemini-api/docs/ephemeral-tokens>.

### 9. Owed transcription items and stream end

- **End message:** with pending audio and the automatic activity detection used
  in item 2, send `{"realtimeInput":{"audioStreamEnd":true}}`. The guide
  describes this as a finalization prompt; the reference allows audio input to
  resume later. With automatic detection disabled, the documented control is
  `activityStart`/`activityEnd`, not `audioStreamEnd`; that is a different setup.
- **Opening frame/item:** input audio is `realtimeInput.audio`; no
  server-side transcription-item opening frame or item identifier is
  **documented**. The interim text field is not documented as opening a
  usage-bearing item, nor is an end prompt documented as opening a new one.
- **Final text:** `serverContent.inputTranscription` is the documented final
  transcription field. It is not documented as closing all usage owed for an
  input item. `usageMetadata` is independent and its ordering relative to final
  text is not guaranteed. General `turnComplete`/`generationComplete` fields do
  not establish a transcription-and-usage closing sequence for this model.
- **Closing with or without usage, including failure:** an item-correlated
  usage-closing frame, a no-usage closing frame, and an exact failed
  transcription/error frame are **not documented** in these references. Do not
  invent an OpenAI-style item ID, an `isFinal` field, or a failure payload.
- **No pending audio:** the server's answer to `audioStreamEnd` with no pending
  audio is **not documented**. With nothing pending, send no end message and
  wait for no new item, rather than assuming an empty flush receives a final.
- **Minimum pending audio and refusal below it:** a numeric minimum and the
  answer below it are **not documented**. The chunk-size recommendation in item
  6 is not a minimum for this message. No particular refusal code can be pinned.
- **Phone:** a phone-specific item lifecycle is **not documented**; this record
  does not expand the stream transport into a phone-call implementation.

The absence of an owed-item opening/closing contract is a **stop for the Gemini
stream engine implementation**. Final transcript text alone cannot prove that
all usage owed at end has arrived. The separately missing usage aggregation
semantics in item 5 also stop that implementation. Neither gap is repaired by
guessing a timeout or treating a missing measurement as zero.

Sources: <https://ai.google.dev/gemini-api/docs/live-api/live-transcribe>;
<https://ai.google.dev/api/live#BidiGenerateContentRealtimeInput>;
<https://ai.google.dev/api/live#BidiGenerateContentServerContent>;
<https://ai.google.dev/api/live#BidiGenerateContentServerMessage>;
<https://ai.google.dev/api/live#UsageMetadata>.

## Missing facts and implementation consequences

The following gaps are part of this record, not invitations to infer fixture
behavior from a similar model or to probe a real vendor session:

| Vendor / item | Not documented in the cited sources | Consequence |
| --- | --- | --- |
| OpenAI 1 | Mint-to-call identity/provenance guarantee | Recorded supplied ruling 3, live test 2026-11-13 accepts the observed session-id equality as proof and lifts the token/call stop; item 1 pins the no-op update. Different id: close own connection, no hangup. |
| OpenAI 2–3 | Guaranteed delta cadence | Ruling 3 and owner ruling 8 select the server-VAD realtime session for both transports. Use documented speech-start/stop and transcription events as activity; the live test demonstrates incremental delivery, not a cadence bound. |
| OpenAI 4 | Hangup success status/body and the already-ended reply | No reply shape/status is invented. The owner requires a bounded best-effort hangup; any answer, failure or timeout changes neither terminal records nor release, and release never waits for it. |
| OpenAI 6 | Exhaustive language-code list, total session audio-byte allowance, numeric prompt/keyword bias limit | Do not invent row limits; bias remains unsupported without a documented numeric limit. |
| OpenAI 8 | Distinct model-specific maximum and idle timeout beyond the generic Realtime maximum | Record the generic 60-minute statement as such; secret expiry is not a call-duration bound. |
| OpenAI 9 | Exact empty-commit error payload/code; numeric nonempty minimum; below-minimum reply | Avoid empty commits; no special short-buffer refusal fixture is justified. Absence of a documented refusal does not itself stop the stream: its end remains time-bounded. |
| Gemini 1–4, 7, 9 | Phone WebRTC/sideband configuration, binding, activity, hangup endpoints/replies and phone item lifecycle | This record authorizes no Gemini phone-call implementation. |
| Gemini 5 | Per-item/per-turn/cumulative usage semantics; a guaranteed usage report per final; thinking/response counter inclusion for this stream; a separate input-text price | **Stream engine stops** on aggregation semantics. Do not assume a text rate or convert estimated per-minute prices into billed seconds. |
| Gemini 6 | Direct API-key WebSocket header authentication; total input byte/token cap | **Stream engine stops** on the documented key-in-URL method; REST headers do not prove WebSocket header support. Do not invent input caps. |
| Gemini 8 | Distinct idle timeout | Keep the documented 10-minute continuous-stream limit; do not use general Live Agent limits instead. |
| Gemini 9 | Owed-item opening/identifier, usage/no-usage/failure closing contract, empty-end answer, minimum pending audio and below-minimum reply | **Stream engine stops** on the missing owed-item lifecycle. Chunk advice and final text alone do not supply it. |

Gemini Live streaming and phone calls remain unsupported because the sources
above do not settle authentication, usage aggregation or the owed-item lifecycle.
