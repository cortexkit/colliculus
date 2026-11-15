# Head reader leases v3: call identity

These samples are real `head_reader.grant`, `head_reader.end`, and
`head_reader.list` handler replies, captured with the in-process runner, catalog,
and controlled millisecond clock used by v2. The frozen v1 and v2 files are
unchanged. `operator_route` and `module_principal` describe attested caller context,
not request parameters.

Grant and end accept optional `call_id`: 1-128 visible ASCII bytes (`!` through
`~`), with no whitespace. Named leases include it in grant and list replies;
unnamed leases omit it to preserve existing replies.

The runner's permission plan admits the module to read the chat, send turns,
and fork answers. A plan generation is the stored version number of that plan;
renewing or replacing a call does not need a new version of the same permissions.

- `call-grant` grants `call-one`.
- `call-renew` renews the same audit row without writing a plan generation.
- `call-replace` closes that row with `replaced_by_call` and opens `call-two` in
  one transaction. Admissions stay unchanged, with no new plan generation.
- `refused-call-renew` shows that `call-one` cannot take the lease back.
- `call-module-end-replaced` is the old call's late end: a successful
  `not_current_call` no-op.
- `call-module-end-current` ends `call-two` from its owning module.
- `call-module-end-expired` is an expired call's successful no-op end.
- `call-list` includes the call identity and retained audit rows.

The same call cannot reopen after replacement, expiry, or any end. Module end
with a call id only ends its own current, unexpired call. Module end without a
call id keeps its existing meaning. Operator end still ends whatever lease is
open, even when it carries a different call id.

Regenerate from the worktree root, returning each generated JSON and SHA256SUMS
from a remote job:

```sh
HEAD_READER_V3_RECORD=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(=head_reader::tests::head_reader_call_vectors_match_real_handlers)'
```

Without `HEAD_READER_V3_RECORD`, the test verifies the exact JSON bytes and
SHA-256 digests without writing. `SHA256SUMS` covers only the JSON samples.
