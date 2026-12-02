# Fusiform catalog.get sample

`one-model-current.json` is the `response` of the case `catalog.get — one model, current` in Fusiform's
`crates/fusiform-module/fixtures/served-payloads.json` at commit `f88c3d90` (file sha256
`161cdb04b4067978690fbd4214352fe85363e72a4ecf4ce5ecade723c83f3885`), copied unchanged apart from
pretty-printing. It carries a decommissioned row (`quality.decommissioned` served as a bare `true`)
next to `wire.api` served as `{value, from}`, and the attachment-limit facts Colliculus ignores.
