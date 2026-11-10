# Speech engine reference evaluation

`ck-colliculus-eval` is an opt-in **live, billable** maintenance runner. It calls
colliculus's OpenAI and Gemini transcription adapters, with bias **off** and
English language, for every WAV clip and every engine in `describe::engines()`.
No live evaluation is run by `cargo test` or any gate. Build it explicitly:

```sh
cargo build --locked -p colliculus-module --features engine-eval --bin ck-colliculus-eval
```

Run it as a **temporary supervised replacement for the `colliculus` module**,
not as an ordinary shell consumer or a differently named module. Stop/drain
normal colliculus work first, temporarily set its supervised launch command to
the built binary with the arguments below, launch once, then restore the normal
`ck-colliculus` command. Disable automatic restart during evaluation. The daemon
must supply its usual `--subc` socket argument, `SUBC_MODULE_ID=colliculus`, and
launch nonce pipe; never copy a nonce or a key into command-line arguments.

Example runner arguments (credential **ids**, never secret values):

```text
--set /absolute/path/to/.cortexkit/internal-docs/research/speech-bias-v1
--output /absolute/path/to/new-eval-results.tsv
--credential openai=invented-openai-credential-id
--credential google=invented-google-credential-id
```

Use the real credential ids granted to `reserved:colliculus` in place of the
invented examples. Credentials are read through `ScopedVault::get_scoped` for
each clip, using the same launch identity and transport as production attempts.
The runner registers the normal engine declaration, waits for HELLO_ACK, rejects
incoming production routes, and does not open or alter the normal media store.
Routing must declare `select_engine` and `engine_evals`. Both routing discovery
and publication use the production prefrontal-routing → striatum fallback.

`--set` defaults to `.cortexkit/internal-docs/research/speech-bias-v1` relative to
the working directory (run from the repository root when using the default).
It must contain `phrases.tsv` (`id`, `text`) and `audio/*.wav` named
`pNN-VOICE.wav`. Voices are discovered, not hard-coded; `pNN-ufuk1.wav` and
`pNN-ufuk2.wav` work too. Every phrase needs audio. The original synthetic set
has 100 clips (20 phrases × 5 voices). Audio is not embedded in the binary.

The runner creates a new TSV, refusing to overwrite an existing file. Its
columns are `model`, `bias`, `phrase`, `voice`, `text`, so the original
`score.py` can score it. Rows are flushed per clip. Provider failures abort the
run without publishing incomplete scores; the partial TSV remains for diagnosis.
Transcripts can contain sensitive speech: choose a private output location.
No credential values or vendor error bodies are printed.

After **all** engines complete, it publishes one `route.engine_eval` per engine:
`kind=transcribe`, `metric=wer`, `score=1-WER`,
`set.id=speech-bias-v1-synthetic`, `set.items=number of WAV clips`, and a shared
Unix-millisecond measurement timestamp. WER sums edit errors and reference
words across clips, exactly like `score.py`; normalization is ASCII-only after
lowercasing, punctuation becomes spaces, and 1/4/28/20 expand to words. If WER
exceeds one, publication stops rather than silently clamping a negative score.
A publication refusal may leave earlier engines published; rerun the whole set
after resolving the refusal, using a fresh output path.

Run after an adapter/model change and whenever reference measurements need
refreshing. **Whenever the reference set changes, rerun every engine.** Routing
compares only the newest shared set id; engines missing that set are unmeasured.
The current id denotes the synthetic set. If clips/reference text or evaluation
conditions change (including adding human recordings or enabling bias), choose
a new canonical set id in the runner and rerun every engine together. Do not
mix scores from different corpora or bias settings under the same id.

## Offline scorer regression

`fixtures/phrases.tsv`, `fixtures/results.tsv`, and `fixtures/score.py` are
verbatim snapshots from `.cortexkit/internal-docs/research/speech-bias-v1/`,
retained to check the Rust scorer offline. `score-py-counts.tsv` was generated
with that Python scorer's `norm()` and `wer()` functions: 400 rows in four
model/bias groups, each with 895 reference words. The Rust regression compares
integer error/word totals, not rounded percentages, without executing Python
or contacting a provider during gates.
