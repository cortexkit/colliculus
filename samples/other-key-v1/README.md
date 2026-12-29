# A second key at a key's own spending limit

These are the requests about admissions that Voice and Media sends to AI Model
Routing for one voice message, in order, each with the answer of a fake AI Model
Routing. The provider has two keys: `fixture-credential` has reached its own
spending limit. Media orders, dictation and calls ask in the same way.

| File | What happens |
| --- | --- |
| `changed_key.json` | The first key is refused, `other_key` brings the second one, and the first admission is given back unstarted. Spending Tracker is still adding up, so the second admission is renewed before it starts. Then it's allowed, starts and ends. Reports name the admission's original id, also after the renewal. |
| `no_key_left.json` | The second key has reached its limit, too. The next question names the second admission and both keys, and gets `no_other_key`. Nothing is sent to the provider. |

Replaying them needs two changes: the times, and the `expected_pin` of a renewal,
which repeats what the answer before it said in `pin`.

The test compares the files, their list and `SHA256SUMS`. Write them again from a
writable checkout:

```sh
COLLICULUS_REGENERATE_OTHER_KEY_SAMPLES=1 cargo test -p colliculus-module --locked --all-features other_key_samples_replay_the_requests_to_routing
```
