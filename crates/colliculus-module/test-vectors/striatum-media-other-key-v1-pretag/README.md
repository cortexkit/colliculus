# Voice and Media: another API key before starting a job

These synthetic `route.account_for` request and reply pairs come from the normal
routing handler with `media_other_key` served. They use the same media decision
and conversation as a held admission named `original`, except the unknown-ID
case. All IDs, model names, and credential references are test data.

- `grant.json`: `alternate` reserves a second API key and has its own pin and lease.
- `exhausted.json`: the list covers every applicable key.
- `unknown.json`: no key is offered and exhaustion is not known.
- `invalid-limited-keys.json`: the list omits the original's credential.
- `invalid-admission-id.json`: the named admission has already been released.

The original is released only after the grant and the list checks. A caller
starts or releases the grant using its own admission ID, not the original ID.

The handler test `declared_media_other_key_serves_voice_and_media_samples`
checks the declaration and compares the captured bytes and `SHA256SUMS`. Regenerate
these samples with `UPDATE_MEDIA_OTHER_KEY_VECTORS=1` in the focused Linux test.
