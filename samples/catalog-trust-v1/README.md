# Model catalog trust on voice and media

These are canonical JSON exchanges from Colliculus using fake catalog trust,
routing and vendor peers. They show what an app receives when the signed model
catalog is withdrawn, or when it can't be checked whether it was withdrawn.

Every refusal and ending uses the code `engine_unavailable`. The stable
`reason` in its detail tells the cases apart:

| `reason` | Meaning | Retry |
| --- | --- | --- |
| `catalog_withdrawn` | CortexKit stopped using its model list. | Permanent: wait for a verified list. |
| `catalog_unchecked` | The model list can't be checked right now. It was not withdrawn. | Transient, with `retry_after_ms`. |
| `catalog_unavailable` | An ordinary outage of the model catalog, as before. | Transient. |

A request error carries `reason` directly in `detail`. An `ended` event, an
ended answer and a failed job carry it in `failure.detail`. Apps write their
own sentence from the reason; the English `message` is not for display.

| File | Exchange |
| --- | --- |
| `call-key-withdrawn.json` | A `realtime.token` request refused before a vendor key is read. |
| `call-key-unchecked.json` | The same request when trust can't be checked. |
| `openai-call-ended.json` | The `realtime.watch` `ended` event and the idempotent ended answer of a call on OpenAI's realtime model. |
| `gpt-live-call-ended.json` | The same for a GPT-Live call. |
| `gemini-call-ended.json` | The `ended` event of a Gemini Live call. |
| `phone-dictation-ended.json` | The `ended` event of phone dictation. The phone keeps its text. |
| `computer-dictation-ended.json` | Computer dictation's terminal answer, with the final text already heard. |
| `voice-message-withdrawn.json` | A `media.submit` request refused. |
| `voice-message-unchecked.json` | The same request when trust can't be checked. |
| `voice-message-failed.json` | The `media.status` answer of a job that was waiting when the catalog was withdrawn. |

Only a withdrawal ends running calls and dictation. When trust can't be
checked, they continue and new requests are refused.

The tests compare canonical JSON from the served paths. Regenerate from the
repository root:

```sh
UPDATE_CATALOG_TRUST_SAMPLES=1 cargo test --locked --all-features catalog_trust_sample
(cd samples/catalog-trust-v1 && shasum -a 256 README.md *.json > SHA256SUMS)
cargo test --locked --all-features catalog_trust_sample
```
