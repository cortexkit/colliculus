# Spend limit on voice and media

These are canonical JSON exchanges from Colliculus using a fake Spending
Tracker and fake routing and vendor peers. They use the media role's
`spend_limit_reached` code, not a routing or vendor quota refusal.

Version 1.1 adds `reason` to every terminal detail, names the paying key in the
questions to the Spending Tracker, and adds the samples about a key's limit and
about totals that can't be read.

Version 1.2 adds the three `…-not-checked.json` samples. The others are unchanged.

Version 1.3 adds the three `…-unsettled.json` samples.

| File | Exchange |
| --- | --- |
| `voice-message-refused.json` | A paid voice-message `media.submit` refused before admission. |
| `voice-message-refused-unsynced.json` | The same request refused because the other computers' totals can't be read. |
| `voice-message-key-limit.json` | `media.status` of a voice message that was accepted and then ended before it was sent, because the provider key that routing chose has reached its own limit. |
| `voice-message-card.json` | The same request refused while a Locked approval card is open. |
| `voice-message-not-checked.json` | The same request refused after 15 seconds without an answer from Spending Tracker when a spending limit applies and no outage allowance is available. |
| `call-key-not-checked.json` | A `realtime.token` request refused for the same reason after ten seconds. |
| `call-ended-not-checked.json` | The `ended` event and the ended answer of a GPT-Live call that went on for five minutes without an answer from Spending Tracker and had no outage allowance left. |
| `voice-message-unsettled.json` | A paid voice-message `media.submit` refused after fifteen seconds because Spending Tracker hasn't added up earlier spending yet. |
| `call-key-unsettled.json` | A `realtime.token` request refused for the same reason after ten seconds. |
| `call-ended-unsettled.json` | The `ended` event and the ended answer of a GPT-Live call whose allowed minute ran out while waiting for the next one to be checked. |
| `call-key-refused.json` | A `realtime.token` request refused before Colliculus reads a vendor key. |
| `dictation-ended.json` | Computer dictation's terminal answer with final text already heard and the limit in its failure. |
| `dictation-ended-unsynced.json` | The same end because the other computers' totals can't be read. |
| `call-ended.json` | The `realtime.watch` `ended` event, the idempotent ended answer and the usage of a GPT-Live call that reached the limit. The limit is in the event's and the answer's failure. |

Request Error frames carry the shared nested `detail.limit` and optional
`detail.card_id`. Terminal failures instead use media's flat, string-only
detail. It always has `reason`: `limit_reached`, `totals_unsynced`, or a word that
the Spending Tracker adds later. In the nested `detail.limit` the Tracker leaves
`reason` out when the limit was reached. Say "limit reached" only for
`limit_reached`; the `message` is worded by that rule. For `totals_unsynced`,
`retry_after_ms` is a minute and not the end of the limit's period. A limit with
`scope` `sign_in` belongs to one key, whose id is in `id`.

`spend_check_unavailable` says that nobody could check, never that a limit was
reached. It has no `limit`, is transient, and nothing was paid for the refused request.

`spending_unsettled` is also transient, but it means Spending Tracker answered
that it couldn't check yet. A running call keeps the usage from its allowed time.

Money is in integer US nanodollars (decimal strings in terminal
detail). An open card does not authorize spending. Retry the same initial
request after approving it; live work interrupted mid-session has ended.

The tests compare canonical JSON from the served paths. See [the Astrocyte
samples](astro/README.md) for request and usage pairing. The tests replace minted
IDs with stable fixture values. Regenerate from the repository root:

```sh
UPDATE_SPEND_LIMIT_SAMPLES=1 cargo test -p colliculus-module --locked --all-features spend_limit_sample
UPDATE_SPEND_LIMIT_SAMPLES=1 cargo test -p colliculus-module --locked --all-features spend_unsettled_sample
(cd samples/spend-limit-v1.3 && shasum -a 256 README.md astro/* *.json > SHA256SUMS)
cargo test -p colliculus-module --locked --all-features spend_limit_sample
cargo test -p colliculus-module --locked --all-features spend_unsettled_sample
```
