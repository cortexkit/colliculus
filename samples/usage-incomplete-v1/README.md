# Unknown job costs and caller purposes

These are individual records from `usage.read`, served by Voice and Media over
an invented catalog and fake providers. The recorder replaces generated work and
record IDs with stable examples. All other record fields come from the handler.

- `failed-old-reader.json` and `failed-new-reader.json` show the same failed job.
  The new reader advertises `media-usage-incomplete/v1` in the daemon catalog
  and gets `incomplete: true`. An old, missing or unreadable reader gets the
  same record without that member. No other member changes, and the full record
  stays in the feed. The `usage_recorded` bus event tells the reader to poll the
  feed; the job record carried on that event omits the member too.
- `cancelled.json` shows a sent job cancelled before the provider returned its
  charges. The amount is unknown, not zero; do not estimate the remainder.
- `voice-call.json`, `dictation.json` and `voice-message.json` show the purpose
  labels. A purpose describes how the work was used; it does not grant access or
  affect the charge. The label is kept as written on every delivery.
- `agent-media.json` was ordered by an agent for its own media work. The caller
  names the agent without a purpose.

Verify the served records against the fixtures with:

```sh
cargo test -p colliculus-module --locked --all-features --test samples usage_incomplete_samples_replay_served_records
```

Set `COLLICULUS_REGENERATE_USAGE_INCOMPLETE_SAMPLES=1` to write the fixtures and
`SHA256SUMS` before comparing them:

```sh
COLLICULUS_REGENERATE_USAGE_INCOMPLETE_SAMPLES=1 cargo test -p colliculus-module --locked --all-features --test samples usage_incomplete_samples_replay_served_records
```
