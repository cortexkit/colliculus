# `awaited_work` v1 handler samples

`requests-and-replies.json` captures `agent-orchestrator/v1` as served by
Prefrontal with `cortexkit-role-agent-orchestrator` 0.3.0 and
`awaited-work-card/v1`. Each entry contains
a request envelope and the handler's success body. `scope_kind` describes the
daemon-stamped route used for the call (`null` means unscoped); it is not part
of the request. `SHA256SUMS` pins the JSON bytes.

The calls are in order: register the provider instance with `sync`, open
`direct-job` on a head scope with an approval card and `program-job` on a
codemode run scope without one, then set a card on `program-job` through
`progress`. After the run scope closes, `list` shows both cards. A `progress`
on the direct item without `card_id` clears its card; the next `list` omits
`card_id` on `direct-job` only.
The provider restates both items under a new instance with `sync`, finishes
`program-job` (which clears its card), and cancels `direct-job`.

To regenerate the capture from the repository root:

```sh
UPDATE_AWAITED_WORK_VECTORS="$PWD/test-vectors/awaited-work-v1" \
  cargo nextest run --locked -p prefrontal-base --lib \
  -E 'test(=awaited_work::tests::codemode::vectors::awaited_work_vectors_match_real_handler)'
```

Omit `UPDATE_AWAITED_WORK_VECTORS` to verify the samples. On a read-only
checkout, set it to a writable directory and copy the generated files back.
