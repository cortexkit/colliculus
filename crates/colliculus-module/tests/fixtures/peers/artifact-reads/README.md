# Artifact reads by a head's tool provider

Open the Prefrontal management route under the same head scope as the incoming
tool call. In production the daemon stamps the route with the carrier (here,
`reserved:colliculus`) and scope. The provider sends only the `artifactId` and,
for `artifact.read_range`, the byte offset and length. Prefrontal checks that
the stamp still matches the live scope epoch and that its Alfonso (the head
agent) has not retired. It uses the route's project binding and applies the
Alfonso's read rules: files do not need to be sealed, but this grant does not
include ask attachments addressed by `requestID`.

The test captures these frames from the real management handler through
`ModuleHarness`. The IDs and audio header bytes are synthetic.

| Sample | Expected reply |
| --- | --- |
| `stat.json` | The Alfonso's sealed file metadata, including its whole-file SHA-256 |
| `read-range.json` / `read-range.bin` | Eight raw bytes from offset four, with `FLAG_BINARY`, on a second route under the same scope |
| `refused-foreign-project.json` | `artifact_foreign_project` for another Alfonso's artifact in a different project |
| `refused-stale-scope.json` | `artifact_head_scope_required` after the scope's epoch advances |

Each sample records the request, reply frame type and flags, and either the JSON
reply or the raw body filename, size, and SHA-256. `SHA256SUMS` pins all captures.

## Verify and regenerate

From the repository root on the Linux runner:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(=artifact_range_tests::provider_tests::scoped_provider_read_vectors)'
(cd test-vectors/artifact-provider-reads-v1 && sha256sum -c SHA256SUMS)
```

To recapture, set `UPDATE_ARTIFACT_PROVIDER_READ_VECTORS=1` for the nextest
command, or set it to a writable output directory on a read-only checkout.
Refresh the checksums after retrieving the captures:

```sh
(cd test-vectors/artifact-provider-reads-v1 && sha256sum *.json *.bin | sort -k2 > SHA256SUMS)
```
