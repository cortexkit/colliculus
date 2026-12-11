# Spend limit on voice and media

These are canonical JSON exchanges from Colliculus using a fake Spending
Tracker and fake routing and vendor peers. They use the media role's
`spend_limit_reached` code, not a routing or vendor quota refusal.

| File | Exchange |
| --- | --- |
| `voice-message-refused.json` | A paid voice-message `media.submit` refused before admission. |
| `voice-message-card.json` | The same request refused while a Locked approval card is open. |
| `call-key-refused.json` | A `realtime.token` request refused before Colliculus reads a vendor key. |
| `dictation-ended.json` | Computer dictation's terminal answer with final text already heard and the limit in its failure. |
| `phone-dictation-ended.json` | The `realtime.watch` `ended` event that ends phone dictation at a limit, with the limit in its failure. The phone keeps its text. |
| `call-ended.json` | The ended watch event, idempotent ended answer and usage after the voice says the limit was reached and hangs up. |

Request Error frames carry the shared nested `detail.limit` and optional
`detail.card_id`. Terminal failures instead use media's flat, string-only
detail. Money is in integer US nanodollars (decimal strings in terminal
detail). An open card does not authorize spending. Retry the same initial
request after approving it; live work interrupted mid-session has ended.

The tests compare canonical JSON from the served paths. See [the Astrocyte
samples](astro/README.md) for request and usage pairing. The tests replace minted
IDs with stable fixture values. Regenerate from the repository root:

```sh
UPDATE_SPEND_LIMIT_SAMPLES=1 cargo test --locked --all-features spend_limit_sample
(cd samples/spend-limit-v1 && shasum -a 256 README.md astro/* *.json > SHA256SUMS)
cargo test --locked --all-features spend_limit_sample
```
