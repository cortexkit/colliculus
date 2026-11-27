# Federated route-bind wire fixtures

The JSON bytes are copied unchanged from `crates/subc-protocol/tests/golden/`
in `CortexKit/subconscious` at commit `952f56ebbc0a9e20da8722f179a2c858be83208d`,
and are byte-identical on its master at `c43b5cb0c`.
`SHA256SUMS` pins both versions: one without a remote agent claim and one with it.
The service wire test feeds these bytes into the SUBC SDK and Colliculus's
route-bind handler; the claimed agent does not replace the opener's principal.
