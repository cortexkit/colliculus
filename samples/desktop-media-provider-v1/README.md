# Media provider declaration

Tag: `desktop-media-provider-v1`. `media-provider-v1-declaration.json` is the
`media-provider/v1` role declaration Voice and Media publishes in the daemon
catalog (`role_declarations["media-provider/v1"]` for `colliculus`). It is
generated from the real manifest code over a fixed invented catalog, with keys
for `openai`, `google` and `elevenlabs`. Live computers list the providers
their own keys and prices allow, so the engine list differs there; the
provider ids on a live computer also include values such as
`openai-platform`, `fal` and `replicate`.

A Settings reader takes the distinct `engines[].provider` values whose
`local` is false. The `preferred` list is present even when empty, telling routers
that local engines without a bias limit can accept work with vocabulary hints and
report that they dropped those hints. The `word_times`
group means callers can request word times without excluding engines that have
none. `SHA256SUMS` covers the file. The test
`media_provider_declaration_sample_matches_the_manifest` fails if the
manifest code stops producing these bytes.
