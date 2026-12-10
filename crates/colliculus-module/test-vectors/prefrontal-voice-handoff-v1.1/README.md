# `voice-handoff-v1`

- `grant-say-unavailable.json`: A voice grant refused for a head whose active persona doesn't use `say`.
- `say-handoff.json`: A linked reply to a hand-off, with its `say` result and display write.
- `broca-tag-read-voice-steer.json`: Broca's full 1 Dec re-recording, with a synthetic project root, session IDs, and Colliculus send IDs. The `say_voice_handoff_routes_broca_steer_by_stamped_send_id` test uses the entry and part for tag 431807, a Colliculus hand-off steered into an active runner turn. That reply has the stamped `sender` and `send_id`, but no `client_message_id` or `host` field.
- `say-voice-module-missing.json`: The `say` result and unlinked display write with no catalog provider.
- `say-voice-module-ambiguous.json`: The `say` result and unlinked display write with two catalog providers.
- `say-person-reply.json`: A new capture of unchanged person-reply behavior, byte-compared with and without the hand-off branch.
- `voice-reply-accepted.json`, `voice-reply-no-call.json`, `voice-reply-duplicate.json`: The real management request (with the fixture's generated agent ID normalized) and each terminal response.
- `voice-reply-keyed-progress.json`, `voice-reply-keyed-done.json`: The management request for a `say` with `key` and without `done` (a progress note), and with `key` and `done: true` (the final answer). The request carries `say`'s `key` as given, and `done` only when it is true. An unkeyed `say` sends neither member, as in `voice-reply-accepted.json`.
- `voice-reply-transport-failure.json`: The request sent three times when the connection drops before each answer, with the unchanged `say` result.
- `SHA256SUMS`: SHA-256 digests of the JSON samples.

Run the two commands below from the repository root to rewrite the samples and their checksums. Without `VOICE_HANDOFF_RECORD`, the same tests compare each sample byte for byte instead.

```sh
VOICE_HANDOFF_RECORD=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/head_reader_voice_handoff_grant_requires_active_say|say_voice_handoff_(links|requires_one|person_reply|posts_replies|passes_say|drops_after_transport)/)'
(cd test-vectors/voice-handoff-v1 && shasum -a 256 *.json > SHA256SUMS)
```
