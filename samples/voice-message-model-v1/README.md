# Voice message model

These are whole `role_declarations` maps from Voice and Media's handler, and the
settings schema it sends to the daemon. A fake Local AI Engine offers Qwen3-ASR
(4 seconds per minute of audio) and Parakeet (17 seconds). No online engine has
a key, so none appears in `engines`; it can still be named in a fallback ladder.

| File | Choice | What the daemon sees |
| --- | --- | --- |
| `declaration-automatic.json` | Automatic | Qwen3-ASR is preferred; there is no voice-message ladder. |
| `declaration-parakeet.json` | Parakeet (on this computer) | Parakeet is preferred ahead of Qwen3-ASR even though it takes more than the 15 seconds per minute that Automatic allows. There is no ladder. |
| `declaration-gemini.json` | Google Gemini 4 Hydrogen | `preferred` is empty. The ladder starts with Gemini 4 Hydrogen, followed by Qwen3-ASR, the other online engines and the apps' recognizers. |
| `settings-schema.json` | — | The daemon's schema contains the picker and keeps `voice_message_order` and `local_speech_model` readable but hidden. |

The drift test compares complete file bytes and the list of files. `SHA256SUMS`
pins every other file in the set. To regenerate from a writable checkout:

```sh
COLLICULUS_REGENERATE_VOICE_MESSAGE_MODEL_SAMPLES=1 cargo test -p colliculus-module --locked --all-features voice_message_model_samples_replay_served_handler_bytes
```
