# `route.media_choices` v1

These compact request/reply bodies are captured byte for byte from the real
routing frame dispatcher. The enclosing pair has no trailing newline.

The attested `reserved:colliculus` caller owns the declared
`colliculus.agent.image`, `.video`, `.speech` and `.transcription` consumers.
A nonce-verified fixture module declares the engines in the recorded Fusiform
media catalog (version `0`; see `crates/striatum-module/fixtures/IMPORTED.md`).
The fake vault holds only Fal and Deepgram media API keys. The `future-kind` request uses the
admitted image consumer and returns an empty list. No real credentials or
services are used.

`SHA256SUMS` pins the five pairs. Regenerate through the frame handler with
`UPDATE_ROUTE_MEDIA_CHOICES_VECTORS=1 cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(=routing_v1::media_choices_tests::media_choices_vectors_match_served_frames)'`.
The same test without the environment variable checks the recorded bytes and
the manifest for drift.
