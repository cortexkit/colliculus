# Head reader board v1

These samples are real `head_reader.board` handler replies captured with an
in-process store, a synthetic agent and call, and a controlled millisecond clock.
`module_principal` describes daemon-attested caller context, not a request field.

Only the `reserved:colliculus` principal outside any head or worker scope can
read, while it holds the called agent's live voice-front lease for the requested
`call_id`. Apps and other modules cannot use this operation. Readers should
match on the error code; the message is for people.

- `admitted` includes only live lanes and open items, a count of done items in
  each lane, a blocked item's plain wait description, and an ISO-8601 ETA.
- `empty-board` is an admitted read with no live lanes, not a refusal.
- `refused-principal` rejects a different module.
- `refused-no-lease` rejects a call without a voice-front lease.
- `refused-expired` rejects a lease at its expiry time.
- `refused-call-mismatch` rejects a different call from the current lease's call.

`board_seq` is the same board change counter carried by `board_changed.v1`.
Omitted optional item fields have no value; no board refs are exposed.

Regenerate from the worktree root, returning each generated JSON and SHA256SUMS
from a remote job:

```sh
HEAD_READER_BOARD_V1_RECORD=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(=head_reader::tests::board::head_reader_board_vectors_match_real_handlers)'
```

Without `HEAD_READER_BOARD_V1_RECORD`, the test verifies the exact JSON bytes and
SHA-256 digests without writing. `SHA256SUMS` covers only the JSON samples.
