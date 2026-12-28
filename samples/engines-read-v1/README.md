# Model availability

These are formatted management replies from Voice and Media's handler to
`{"method":"colliculus.engines","params":{}}`. The fixture uses two compiled
online models and a fake Local AI Engine. It doesn't call any providers.

| File | Caller | What the app sees |
| --- | --- | --- |
| `mixed.json` | Connected Devices | Qwen3-ASR is ready and Automatic would put it first. Parakeet isn't installed, the Google model needs a key, and the OpenAI model needs a new sign-in. |
| `no_local_engine.json` | Connected Devices | The Local AI Engine isn't installed, and there is no `automatic` member because no model on the computer would go first. |
| `refused_plain_direct.json` | A local program | Only Connected Devices and the trusted desktop app can read model availability. |

An app should allow for state strings it doesn't recognize. When `automatic`
is absent, AI Model Routing decides which online engine to choose.

The drift test compares the formatted replies, the entire file list and
`SHA256SUMS`. Regenerate from a writable checkout:

```sh
COLLICULUS_REGENERATE_ENGINES_READ_SAMPLES=1 cargo test -p colliculus-module --locked --all-features engines_read_samples_replay_served_handler_bytes
```
