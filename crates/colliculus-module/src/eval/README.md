# Operator speech reference evaluation

Evaluation is a tool for the owner of this module. It pays for every recording
without an approval card, and any program of the same user can start it. So
released programs don't have it: build `ck-colliculus` with
`--features operator-eval` to get it. In such a build, evaluation runs inside the
normal service; there is no need to edit the daemon entry or supply credential
ids. This is **live, billable** work; no live run starts during builds or gates.

## Start once, then poll

Use the daemon's local management caller to send this request to colliculus:

```json
{"method":"colliculus.eval_start","params":{"set_dir":"/absolute/path/to/reference-set","output":"/private/path/to/new-eval-results.tsv","bias":false}}
```

Only the daemon's `Principal::Direct` caller is admitted (the handler names it
`direct`). That is any local program that can read the daemon's connection key;
it doesn't prove that a person asks. Reserved modules, including
Callosum, agents, and unverified callers receive `not_allowed` for both eval
operations. These are module management operations, not media role operations.

`bias` defaults to false. For a bias-on comparison, repeat with `bias: true` and
a fresh output path; terms come from `set_dir/bias.txt`. Neither run publishes
routing accuracy unless `publish_as` is supplied. Routing compares bias-off
accuracy only: `bias: true` together with `publish_as` receives
`eval_invalid_params` before any jobs start.

The success envelope is `{"result":{"run_id":"..."}}`. Start returns immediately
once paths are validated and the background run is scheduled. The output must
not exist; the runner never overwrites a prior run. A second start while a run
is active receives `eval_running`. To inspect the run, send:

```json
{"method":"colliculus.eval_status","params":{"run_id":"the-returned-run-id"}}
```

The result contains `run_id`, `state`, `clips_done`, `clips_total`, and `engines`.
During `running`, progress counts clip/engine jobs, so 100 clips across two
engines means 200 total. On `done`, each engine entry contains `provider`,
`model`, raw `wer`, `clips_without_text`, and `engine_eval_accepted`.
A clip the engine answers without a transcript (a vendor refusal or an
empty result) is written with empty text, scores as all deletions, and counts
in `clips_without_text`; the run continues. Without `publish_as`,
`engine_eval_accepted` is false and no publication is attempted. With
`publish_as`, a rejected or timed-out routing publication is shown as false;
inspect routing health and rerun all engines with a fresh output path. On
`failed`, `reason` is a refusal/failure code or a
fixed local error identifier, never vendor text. Any other job failure
(admission, key or transport) fails the run, which then publishes no scores,
including for engines that finished earlier.

Only the last run is retained, in memory. A new run replaces its status, and
restarting colliculus forgets it. Shutdown aborts and joins the evaluator before
stopping jobs, so an old evaluator cannot submit into a replacement instance.
The partial TSV remains on disk for diagnosis.

## Admission, spend, and phone responsiveness

Every clip is uploaded to the normal object service under the operator's
principal and submitted to the normal job lane, pinned to a declared provider
and model. The internal-only submission has an `operator_eval` origin and no
selection decision. Wire `media.submit` still requires `decision_id` for remote
work. Routing `account_for` admits the pinned engine without a decision; then
normal live-admission checks, scoped vault reads, adapters, attempt accounting,
usage feed and `run_finished` release are used unchanged. Astrocyte sees the
spend with caller `direct` and selector `origin=operator_eval`.

The evaluator waits for one job at a time. Evaluation uses the ordinary long
lane, never the interactive slot reserved for phone requests. It does not send
`engine_report`: there is no selecting decision to key it to, and reference
clips are not production speed measurements. Routing publication uses the same
prefrontal-routing → striatum fallback as other module calls. Routing must
advertise `engine_evals` (and its required `select_engine` group).

## Reference set and measurement

The set directory contains `phrases.tsv` (`id`, `text`) and `audio/*.wav` named
`pNN-VOICE.wav`. Every phrase needs audio. Voices are discovered, not hard-coded;
`pNN-ufuk1.wav` and `pNN-ufuk2.wav` work too. The original synthetic set has 100
clips (20 phrases × 5 voices). Transcription uses English.

With `bias: true`, `bias.txt` must contain one comma-separated line of terms.
Terms are trimmed, empty entries are dropped, and each term has weight 1.0.
A missing file or no remaining terms receives `eval_invalid_set`. While the
feature's `bias_remote` setting is off, `bias: true` receives
`eval_names_not_allowed`: these names go to cloud engines like any others. While the
feature's `media` setting is `local_only`, `colliculus.eval_start` receives
`privacy_local_only`, because every evaluated engine runs in the cloud. Jobs submitted
through `media.submit` send audio and names to local engines, and to cloud
engines only if the feature's privacy rule allows it. In both cases the engine's
`bias_limit` caps the terms, and `BiasApplied` records used/dropped counts.

The TSV columns are `model`, `bias`, `phrase`, `voice`, `text`, compatible with
the original `score.py`; `bias` is `on` or `off` for the requested run. Rows are
flushed per completed clip. Transcripts may
contain sensitive speech: choose a private output location.

When `publish_as` is supplied and every engine completes successfully, send one
`route.engine_eval` per engine: `kind=transcribe`, `metric=wer`, `score=1-WER`,
`set.id=publish_as`, `set.items=number of clips`, with a shared Unix
millisecond timestamp. WER sums word edit errors and reference words over the
whole set. If insertions push WER above one, the run fails rather than silently
clamping a negative routing score.

Publish the original synthetic set explicitly with
`publish_as: "speech-bias-v1-synthetic"` (and bias off):

```json
{"method":"colliculus.eval_start","params":{"set_dir":"/absolute/path/to/.cortexkit/internal-docs/research/speech-bias-v1","output":"/private/path/to/new-synthetic-results.tsv","publish_as":"speech-bias-v1-synthetic"}}
```

Run after adapter/model changes or when measurements need refreshing.
**Whenever the reference set changes, rerun every engine.** Routing compares
only the newest shared set id; engines missing that set become unmeasured. If
clips, reference text, or evaluation conditions change (including adding human
recordings), choose a new `publish_as` id and rerun every engine together. Never
mix corpora under one id, and never publish bias-on measurements to routing.

## Offline scorer regression

`fixtures/phrases.tsv`, `fixtures/results.tsv`, and `fixtures/score.py` are
verbatim snapshots from `.cortexkit/internal-docs/research/speech-bias-v1/`.
`score-py-counts.tsv` was generated with that Python scorer's `norm()` and `wer()`:
400 rows, four model/bias groups, each with 895 reference words. Rust tests
compare exact integer error/word totals, not rounded percentages. Gates use
fake adapters and routing/vault peers only; they never call live vendors.
