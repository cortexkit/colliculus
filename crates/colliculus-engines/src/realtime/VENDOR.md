# Realtime transcription vendor facts

Documentation read: 2026-11-13.

This record distinguishes vendor-documented behavior, live-test facts and
implementation choices. Documentation is linked with each fact. **Live-test
facts** are attributed to recorded supplied ruling 3, live test 2026-11-13;
they are not documentation guarantees. **Not documented** means the cited
documentation does not establish the fact, not that the vendor cannot do it.

## OpenAI Realtime — `gpt-live-transcribe`

### 1. Transcription configuration and setup acknowledgement

Computer streams use a **realtime session that only transcribes**, the one the
live test confirmed. The session body is exactly:

```json
{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}}
```

The computer opens `realtime?model=gpt-realtime-2.1` and sends this body as
`session` in a `session.update` event. It appends base64 24 kHz PCM with
`input_audio_buffer.append`. Server VAD commits the buffer at pauses; no
mid-stream client commit is sent. At end, if any audio was appended, send
commits until the server answers that the buffer is empty (item 6). Incremental text is
`conversation.item.input_audio_transcription.delta`; final text is
`conversation.item.input_audio_transcription.completed`. Completion order across
turns is not guaranteed: match `item_id`, not arrival order.

`session.created` is the initial session event; after `session.update`,
`session.updated` acknowledges the effective configuration unless the update
errors. The initial event alone does not acknowledge the later update.

`gpt-realtime-2.1` is the session model, not another engine row: the routed
engine is `openai/gpt-live-transcribe`. In the live test on
2026-11-13 this session delivered 174 transcription deltas and 15 completed
items over 75 s of speech. That test sent its audio over WebRTC; computer
dictation sends it over the WebSocket, which was not part of the live test.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#session.update>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.created>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#session.updated>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create>.

### 2. Usage frames, aggregation and billing units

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
from `vendor_reply` against the routed transcription engine. Connection time is
never a substitute for vendor usage.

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

### 3. Engine-row facts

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
  in these sources. See item 5 for the generic session duration limit.
- **Bias:** transcription `prompt` supplies contextual guidance and `keywords`
  hints literal terms. Keywords must be a single line without `<`, `>`, CR or
  LF. The guide says an overlength prompt is rejected but gives **no numeric
  prompt/keyword bias limit**. A supported feature is not a documented row
  limit: colliculus requires a documented numeric vendor limit before an engine
  can declare `bias_limit` or accept bias.
- **WebSocket authentication:** the server sends the project API key in
  `Authorization: Bearer ...`, not in the URL. The transcription guide points
  to the WebSocket authentication guide. Do not use the newer GPT-Live
  `/v1/live/sessions` protocol as this model's transcription wire protocol.

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/transcription_sessions/methods/create>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.append>;
<https://developers.openai.com/api/docs/guides/realtime-conversations>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/docs/guides/realtime-server-controls>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>.

### 4. Endpoint host, path and catalog-prefix relationship

The endpoint uses `api.openai.com`. Relative to the default catalog API base
`https://api.openai.com/v1`, its path is **under `/v1`**: append the suffix
shown, retaining the base's path prefix and host/port. Map HTTPS to WSS. The
query parameter is separate from the path.

| Purpose | Method / scheme | Vendor path and query | Suffix below `/v1` |
| --- | --- | --- | --- |
| Computer transcription | WebSocket / WSS | `/v1/realtime?model=gpt-realtime-2.1` | `realtime?model=gpt-realtime-2.1` |

Sources: <https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/docs/guides/realtime-websocket>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>.

### 5. Maximum duration and idle limits

The Realtime conversations guide states a **60-minute maximum Realtime session
duration**. This is a generic Realtime statement, not a separate
`gpt-live-transcribe` model-specific duration guarantee. A distinct maximum or
idle timeout for item 1's transcription-only realtime session is **not documented** in
the transcription guide, model page or dedicated session reference. Do not
confuse a configurable server-VAD idle timeout with either.

Sources: <https://developers.openai.com/api/docs/guides/realtime-conversations>;
<https://developers.openai.com/api/docs/guides/realtime-transcription>;
<https://developers.openai.com/api/docs/models/gpt-live-transcribe>;
<https://developers.openai.com/api/reference/resources/realtime/subresources/transcription_sessions/methods/create>.

### 6. Owed transcription items and stream end

- **Server VAD:** item 1's session commits at pauses with
  `input_audio_buffer.committed`; this can open an owed item while the stream
  remains open. Do not send mid-stream client commits.
- **End message:** if any audio was appended, send
  `{type: "input_audio_buffer.commit", event_id: "end_of_input"}`, and again
  after every `input_audio_buffer.committed`, until an error answers it. Appends
  alone receive no confirmation, and a VAD commit can cross later appends on its
  way, so the client can't tell by itself whether audio is still in the buffer.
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
  refuses `vendor_refused`; an error on an open stream after setup fails
  `vendor_refused`, preserving prior finals. After the end, an error is the
  answer to an end commit only if its `error.event_id` names that commit, or if
  it names no event and its `error.type` is `invalid_request_error`. Every other
  one, such as a `server_error`, fails the stream too: the last words may still
  be in the buffer. Our appends carry the `event_id` `audio`, so that the server
  can name them.
  Carry `error.code`, when present, as `provider_code`, never the message.
- **No pending audio:** the commit reference explicitly says an empty input
  buffer produces an error. An exact error code/payload is **not documented**
  there. That error is how the end is recognized: it opens no item, but existing
  owed items still have to close. Send no commit if no audio was ever appended.
- **Minimum pending audio and refusal below it:** a numeric minimum and a
  specific below-minimum error code/message are **not documented** in the commit
  reference or transcription guide. In particular, these sources do not pin a
  100 ms minimum or an `input_audio_buffer_commit_empty` error code. Do not build
  fixtures from an assumed error string. The documented empty-buffer error is
  not a documented answer for every nonempty but short buffer.

Sources: <https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.append>;
<https://developers.openai.com/api/reference/resources/realtime/client-events#input_audio_buffer.commit>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#input_audio_buffer.committed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.completed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#conversation.item.input_audio_transcription.failed>;
<https://developers.openai.com/api/reference/resources/realtime/server-events#error>;
<https://developers.openai.com/api/docs/guides/realtime-transcription>.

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
| OpenAI 1 | Guaranteed delta cadence | The server-VAD realtime session is used. The live test demonstrates incremental delivery, not a cadence bound. |
| OpenAI 3 | Exhaustive language-code list, total session audio-byte allowance, numeric prompt/keyword bias limit | Do not invent row limits; bias remains unsupported without a documented numeric limit. |
| OpenAI 5 | Distinct model-specific maximum and idle timeout beyond the generic Realtime maximum | Record the generic 60-minute statement as such. |
| OpenAI 6 | Exact empty-commit error payload/code; numeric nonempty minimum; below-minimum reply | Avoid empty commits; no special short-buffer refusal fixture is justified. Absence of a documented refusal does not itself stop the stream: its end remains time-bounded. |
| Gemini 1–4, 7, 9 | Phone WebRTC/sideband configuration, binding, activity, hangup endpoints/replies and phone item lifecycle | This record authorizes no Gemini phone-call implementation. |
| Gemini 5 | Per-item/per-turn/cumulative usage semantics; a guaranteed usage report per final; thinking/response counter inclusion for this stream; a separate input-text price | **Stream engine stops** on aggregation semantics. Do not assume a text rate or convert estimated per-minute prices into billed seconds. |
| Gemini 6 | Direct API-key WebSocket header authentication; total input byte/token cap | **Stream engine stops** on the documented key-in-URL method; REST headers do not prove WebSocket header support. Do not invent input caps. |
| Gemini 8 | Distinct idle timeout | Keep the documented 10-minute continuous-stream limit; do not use general Live Agent limits instead. |
| Gemini 9 | Owed-item opening/identifier, usage/no-usage/failure closing contract, empty-end answer, minimum pending audio and below-minimum reply | **Stream engine stops** on the missing owed-item lifecycle. Chunk advice and final text alone do not supply it. |

Gemini Live streaming and phone calls remain unsupported because the sources
above do not settle authentication, usage aggregation or the owed-item lifecycle.
