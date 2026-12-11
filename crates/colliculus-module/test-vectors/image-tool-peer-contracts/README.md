# Image tool peer wire references

- `select-media.request.json`: copied from the `striatum` repository at commit `9f92ef7e3`, path `test-vectors/route-attributed-agent-v1/select-media.request.json`.
- `consent-file-reply.json`: copied from the `cingulate` repository at commit `af9880f`, path `test-vectors/consent-card-no-answer-v1/file-reply.json`. The `consent.request` reply has the same envelope and `elicitation_id` field for each card kind.
- `tool-refusal.generated.json` and `locked-card.generated.json`: recorded from the enabled tool handler and its management call. The card follows `docs/contracts/consent-requester-v1.md` and `docs/contracts/consent-requester-v2.md` in the same `cingulate` commit. Regenerate with `UPDATE_IMAGE_TOOL_SAMPLES=1 cargo test --locked --all-features -p colliculus-module --lib image_tool`.
