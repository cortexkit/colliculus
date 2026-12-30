The `media` tool is for Fonso sessions, including their code programs, not
workers. List engines first, choose one, then pass its exact `provider` and
`model` to `media` to generate. Routing does not substitute another engine.
Access, privacy rules, or prices can change after you list models.

## List and choose an engine

Call `media` with `action: "models"` and a `kind`: `image`, `video`, `speech`,
or `transcription` when enabled.
It returns `{kind, models}`. Each model has `provider`, `model`, `local`, `limits` and
`prices`; a speech model also has `voices`, and a video model has `durations_s`,
the only clip lengths it makes. A transcription model lists the kinds of file
it reads as `formats`. `typical_output` is an example that the model
accepts. Use the reported limits and supported values, not guesses about what a
provider accepts. A model that needs a picture lists its formats, byte limit,
minimum dimensions and accepted width-to-height ratios under `start_image`.
Omit optional fields when
you want the engine's default.
For providers listed in `unusable_keys`, the person needs to sign in again or
replace the key in Credential Vault.

## Start a task

Call `media` with `action: "generate"`, `kind`, `provider`, and `model`, plus
the inputs for that kind:

| Kind | Required inputs | Optional inputs |
| --- | --- | --- |
| `image` | `prompt` and exactly one of `size` (for example `512x512`) or `aspect_ratio` (for example `1:1`) | `resolution` only with `aspect_ratio` on engines that use resolutions rather than discrete sizes; `format`; `count` from 1 through 4 (default 1) |
| `video` | `prompt`, `duration_s` from the model's `durations_s` list, and either `start_image` for models that list it or `aspect_ratio` for other models | `resolution`, `audio` (default `false`, only request `true` for a model that supports it) |
| `speech` | `text`, `voice` copied from the model's `voices` list | `format` |
| `transcription` | `artifact_id` of readable audio in your own or your project's artifacts | `language` supported by the model |

Prompts and speech text must not be blank. Speech engines without declared
voices are not offered. Supply only supported dimensions and formats. An
image batch is one task with one job per image. Do not send arguments from
another action or kind.

To make a video from a picture, first make an image and wait for its artifact.
Then call `media` with `action: "generate"`, `kind: "video"`, `provider: "fal"`,
`model: "fal-ai/kling-video/v3/pro/image-to-video"`, `prompt: "The fern sways in
the breeze"`, `duration_s: 5`, and `start_image` set to the picture's `artifact_id`.
Use a readable picture from your own or your project's artifacts. Do not send
`aspect_ratio`: the video takes its shape from the picture.

A transcription model reads audio files. Only `speechmatics` `enhanced` and
`revai` `machine` also read a video file, and only MP4 (`video/mp4`). For any
other model or kind of video, save the sound as an audio file first. A file that
the model can't read is refused with the kinds it takes in `detail.formats`.

The names of Fonsos, projects and modules go along with a transcription if the
model takes such hints and the person's privacy settings allow it.

## Cost

A priced model lists `est_cost_nanos` and `max_cost_nanos` for a typical
output: one image, a five-second video without audio, 1,000 characters of
speech, or one minute of transcription. Amounts are US nanodollars (1 USD = 10⁹).
Your request costs more or less as its count, duration or text length differs
from that. A transcription model whose prices have `keyterms` costs its higher
price when names go along. Use `action: "status"` to see the amounts for your actual request.

- Most engines bill exactly what the request fixes (images, seconds of video,
  characters of text), so the maximum equals the estimate.
- Speech priced on the audio it produces is estimated from the text. Its
  maximum is twice the estimate, and the provider bills what it actually made,
  which can rarely exceed the maximum.
- A remote model listed without an estimate can't be used yet (`price_unknown`).
- A local model costs nothing and needs no spending decision. A transcription model
  with `provider` `local` works on this computer, so the recording doesn't leave it.

If Spending Tracker isn't installed, an order can start without approval. Otherwise
the tool waits up to a minute for a spending decision before refusing the order
with `spend_check_unavailable`; if the person switched Spending Tracker off, it
refuses right away. The outage allowance for voice messages, dictation and calls
does not apply to a Fonso's orders, even for transcription.
If Spending Tracker is still adding up earlier spending, the tool checks again for
up to 30 seconds before returning `spending_unsettled`.

## Follow the task

A successful start replies with `{task_id, status}` and sometimes `card_id`.
`accepted` means the task can start; `waiting_approval` means it is waiting
for a spending decision. Neither means the output is ready. Show or refer to
the approval card if its `card_id` is present; don't submit another task while
waiting for the person.

Call `media` with `action: "status"` and `task_id` to read `kind`, `provider`,
`model`, and `status`.
Status is `accepted`, `waiting_approval`, `running`, `succeeded`, `failed`, or
`cancelled`. Priced tasks include `est_cost_nanos` and `max_cost_nanos`; local
tasks omit both. A waiting task may carry `card_id`. A completed task may list
sealed `artifact_ids`. An image batch can succeed with some missing outputs;
check `failed_count`. A failed task includes `code` and `message`.
If the reply includes `waiting_for`, tell the person its `message` and don't order again.

Look for the completion wake instead of polling in a loop. The wake summary
names the artifacts on success or the code and message on failure. If part of a
failed task was made, it names those artifacts too, so order only the rest. Use
`action: "status"` for structured details. Call `media` with `action: "cancel"`
and `task_id` to stop outstanding work. Cancel returns the same status shape
and does not change a terminal task.
Only the Fonso that started the task can read or cancel it. A terminal task
is retained for 24 hours after delivery and hold settlement.

## Failure messages

Call refusals can carry a `detail.field` for invalid input. The lines marked
retryable are call refusals you can try again after the service recovers; so is
any other refusal whose `detail.retryable` is `true`. A terminal failure does not
retry the generation for you.

When a message says that the provider may still charge, ask the person before you
order the same thing again. A task whose provider has already accepted it goes on
after a restart or an update of Voice and Media, so wait for its wake.
