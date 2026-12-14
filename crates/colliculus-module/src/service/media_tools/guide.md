# Make media

These tools are for Alfonso sessions, including their code programs, not
workers. List engines first, choose one, then pass its exact `provider` and
`model` to the generation tool. Routing does not substitute another engine.
Access, privacy rules, or prices can change after you list models.

## List and choose an engine

Call `media_models` with `kind`: `image`, `video`, or `speech`. It returns
`{kind, models}`. Each model has `provider`, `model`, `local`, `limits` and
`prices`; a speech model also has `voices`. Use the reported limits and supported
values, not guesses about what a provider accepts. Omit optional fields when
you want the engine's default. `transcribe_audio` is not available yet.

## Start a task

Every generation call requires `provider` and `model`, plus the inputs below:

| Tool | Required inputs | Optional inputs |
| --- | --- | --- |
| `generate_image` | `prompt` and exactly one of `size` (for example `512x512`) or `aspect_ratio` (for example `1:1`) | `resolution` only with `aspect_ratio` on engines that use resolutions rather than discrete sizes; `format`; `count` from 1 through 4 (default 1) |
| `generate_video` | `prompt`, `duration_s` (positive integer seconds), `aspect_ratio` | `resolution`, `audio` (default `false`, only request `true` for a model that supports it) |
| `generate_speech` | `text`, `voice` copied from the model's `voices` list | `format` |

Prompts and speech text must not be blank. Speech engines without declared
voices are not offered. For video, choose a model with a declared duration
limit and stay within it. Supply only supported dimensions and formats. An
image batch is one task with one job per image.

## Read and reproduce the estimate

A priced model has `typical_output`, `est_cost_nanos`, `max_cost_nanos`,
`quantities`, and `selectors`. The amounts are US nanodollars (1 USD = 10⁹
nanodollars), for the typical output, not necessarily for your input. The
typical output is one image, a five-second video without audio, or 1,000 ASCII
characters of speech. A remote model can be listed without an estimate when a
needed price is missing; a local model has no estimate or maximum and does not
require a spending verdict.

Each `quantities` entry names the exact rate `key` in `prices` and gives
`quantity / denominator` in that rate's unit. `selectors` records the facts
used to select the rates, such as video resolution or whether audio is on.
Replay the named keys rather than choosing an unqualified rate. For a rate
`{units, exponent, per}`, calculate its cost with integer arithmetic:

```text
ceil(units × quantity × 10^9 / (10^exponent × per × denominator))
```

Round each rate up before adding. For an image batch, multiply the per-job sum
by `count`. For fixed quantities the maximum is the estimate. For speech
priced on predicted output (audio seconds or audio tokens), the maximum is
twice the estimate. The maximum sizes the hold and approval card; it does not
cut off generation or cap what a provider bills.

For speech with input rates, the unit can be UTF-8 bytes, UTF-16 code units, or
Unicode code points. They differ for non-ASCII text. For output seconds, the
estimated quantity is the code-point count divided by 10, rounded up. For
Gemini token-priced speech, use the code-point count divided by 4 for input
tokens, and count × 25 divided by 15 for output audio tokens. Pass those as
fractions to the per-rate cost calculation rather than rounding the token
quantities first.

For example, the following JavaScript program uses only the model listing and
the inputs above. Supply a `callTool(name, arguments)` function that invokes the
named tool from your Alfonso's program and returns its decoded reply. It starts
a real task, so run it only when you want the output. It uses short ASCII text
repeated to the listed typical length so its estimate and maximum match the
amounts in the model listing.

```javascript
async function speakTypicalOutput(callTool) {
  const { models } = await callTool("media_models", {kind: "speech"});
  const engine = models.find(m =>
    !m.local && m.voices?.length && m.quantities?.length &&
    m.typical_output.ascii_characters <= (m.limits["limit.input_bytes"] ?? Infinity));
  if (!engine) throw new Error("No priced speech engine for the typical output");

  let estimate = 0n;
  let outputPriced = false;
  for (const {key, quantity, denominator} of engine.quantities) {
    const {units, exponent, per} = engine.prices[key];
    const numerator = BigInt(units) * BigInt(quantity) * 10n ** 9n;
    const divisor = 10n ** BigInt(exponent) * BigInt(per) * BigInt(denominator);
    estimate += (numerator + divisor - 1n) / divisor;
    outputPriced ||= key.startsWith("rate.output_audio");
  }
  const maximum = estimate * (outputPriced ? 2n : 1n);
  if (estimate !== BigInt(engine.est_cost_nanos) || maximum !== BigInt(engine.max_cost_nanos)) {
    throw new Error("Quote did not match the model listing");
  }

  const length = engine.typical_output.ascii_characters;
  const phrase = "This is a speech sample. ";
  return callTool("generate_speech", {
    provider: engine.provider,
    model: engine.model,
    voice: engine.voices[0],
    text: phrase.repeat(Math.ceil(length / phrase.length)).slice(0, length),
  });
}
```

## Follow the task

A successful start replies with `{task_id, status}` and sometimes `card_id`.
`accepted` means the task can start; `waiting_approval` means it is waiting
for a spending decision. Neither means the output is ready. Show or refer to
the approval card if its `card_id` is present; don't submit another task while
waiting for the person.

Use `media_task {task_id}` to read `kind`, `provider`, `model`, and `status`.
Status is `accepted`, `waiting_approval`, `running`, `succeeded`, `failed`, or
`cancelled`. Priced tasks include `est_cost_nanos` and `max_cost_nanos`; local
tasks omit both. A waiting task may carry `card_id`. A completed task may list
sealed `artifact_ids`. An image batch can succeed with some missing outputs;
check `failed_count`. A failed task includes `code` and `message`.

Look for the completion wake instead of polling in a loop. The wake summary
names the artifacts on success or the code and message on failure. Use
`media_task` for structured details. `media_cancel {task_id}` stops outstanding
work and returns the same status shape; it does not change a terminal task.
Only the Alfonso that started the task can read or cancel it. A terminal task
is retained for 24 hours after delivery and hold settlement.

## Failure messages

Call refusals can carry a `detail.field` for invalid input. The lines marked
retryable are call refusals you can try again after the service recovers. A
terminal failure does not retry the generation for you.
