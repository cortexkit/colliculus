# Colliculus (Voice and Media)

> **Alpha.** Voice and Media is part of the CortexKit alpha, which is open to everybody. It works, but expect rough edges and changes between versions.
>
> **Install:** it comes with CortexKit. On macOS and Linux: `curl -fsSL https://cortexkit.io/install | bash`. On Windows, in PowerShell: `irm https://cortexkit.io/install/win | iex`.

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
