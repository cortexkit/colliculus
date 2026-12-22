# Colliculus (Voice and Media)

> [!WARNING]
> **Alpha.** Colliculus is in early development and is not yet released for general use.
> Breaking changes will happen between versions, including changes to its settings,
> stored data and interfaces. Pin an exact version if you depend on it.

colliculus is the CortexKit module for AI work that isn't a language model
conversation:

- speech to text and text to speech on remote engines;
- image and video generation;
- the live voice front for phone calls with an agent;
- the context builder that gives those engines an agent's names and terms.

Engines that run on this computer stay in Synapse, and engines on the phone stay
in the phone app. All three serve the same media contract, published from the
commons repository as `cortexkit-role-media`, with its conformance kit
`cortexkit-role-media-conformance`.

To report a vulnerability, see [SECURITY.md](SECURITY.md).
