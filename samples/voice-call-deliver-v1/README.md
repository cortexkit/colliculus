# Finished voice call handovers

These are management requests from Voice and Media to Agent Coordination's
`voice.call_deliver` operation. The recorded call is an invented GPT-Live call.

- `with-card.json`: Chat Views stored the card before the handover. The card's
  `-card` id is distinct from the `-end` send id.
- `without-card.json`: the card could not be written. The request has no
  `notice_record` member.
- `repeated.json`: the reply to the first request with a card did not reach
  Voice and Media. The repeat has exactly the same members and values.

Check the files with `sha256sum -c SHA256SUMS` from this directory. Regenerate
them from the module with:

```sh
COLLICULUS_REGENERATE_CALL_DELIVER_SAMPLES=1 cargo test -p colliculus-module --locked --all-features voice_call_deliver_samples_replay_the_finished_calls_handover
```
