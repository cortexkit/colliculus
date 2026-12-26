# Transcription on this computer

Set: `local-speech-v1`.

How Voice and Media shows the speech models that run on the computer itself, and how
their jobs end. An app talks to Voice and Media as for any other engine; the Local AI
Engine behind it does the work. Nothing costs money, needs a key or leaves the
computer. All ids and words are invented.

## Declarations

Each `declaration_*.json` is the whole `media-provider/v1` role declaration in the
daemon's catalog, and at the same time the answer to `role.describe`. The one engine at
a provider and the short lists of formats and languages are examples.

- `declaration_preferred.json`: the model is installed and fast enough here.
  `preferred` lists `{kind, provider, model}`, the best one first. Each entry is also in
  `engines`, with `local: true`.
- `declaration_listed.json`: the model is installed, but its speed isn't known yet, it is
  too slow, or the person chose "Online first". It can still be chosen by name.
- `declaration_without.json`: no local model is installed.

Both `declaration_listed.json` and `declaration_without.json` carry `preferred: []`.
The member is present even when no engine goes first. It tells the router that a local
engine without a bias limit can transcribe a request with vocabulary hints and report
that it dropped them. All three declare `word_times`: a caller can request word times,
and an engine that has none returns `words: []`.

Each other file is one exchange: `request` is the body sent, `frame` names the reply
frame and `answer` is its body as on the wire.

## Transcription order

- `context_for_agent_local_first.json`: `privacy.transcribe.order` tells an app
  to try the local model first when one is available and fast enough.
- `context_for_agent_online_first.json`: the setting changed without a restart.
  Even with the previous `if_version`, the app gets the full pack and its new
  version. The order does not change where the app is allowed to send audio or names.

## Jobs

- `result_done.json`: a finished voice message. `words` is empty: an engine on the
  computer may give no times for the words.
- `result_no_speech.json`: nobody spoke in the recording. This is not a failure.
- `status_language_not_supported.json`: the model noticed a language it doesn't know.
  `detail.language` names it. Only the models that notice this can end this way.
- `status_model_not_installed.json`: the model was removed after it was chosen. The other
  values of `detail.reason` for `engine_unavailable` on a local engine are
  `local_engine_busy`, which always passes, and `local_engine_unavailable`, which
  passes if its class is `transient`.

After any failure in this set, an app can ask AI Model Routing once more without this
engine.

## Regeneration and drift checks

`crates/colliculus-module/tests/samples/local_speech.rs` serves every file from the real
handler, with a fake Local AI Engine behind the real client. The test compares complete
file bytes, the list of files and the sorted `SHA256SUMS`. To record the files again, run
this from the repository root:

```sh
COLLICULUS_REGENERATE_LOCAL_SPEECH_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --test samples voice_message::local_speech::local_speech_samples_replay_served_handler_bytes -- --exact
```
