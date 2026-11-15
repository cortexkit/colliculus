# Phone voice-front exchanges

Tag: `phone-voice-front-v1`. These exchanges come from the real module assembly
and request handler, with fake vendor, core and runner peers. No network or real
credential is used. The principal is `reader`, the agent `invented-agent`.

Token success includes the catalog-derived `connect_url`. This fixture's
loopback URL is illustrative, not a production endpoint. Only volatile token
and reference bytes become documented invented placeholders; all other reply
fields and watch events are served unchanged with the fixture clock.

The set includes token success and `no_head`, `fork_unsupported`, `fork_refused`
refusals; `call_started`, `call_ended`; and `realtime.watch` started, ask and
hand_off tool_call (including `tool`), and ended frames. `frame: response` holds
the result envelope, `error` the bare refusal, and `stream_data` the event body.

```sh
cargo test --locked -p colliculus-module --all-features regenerate_phone_voice_front_samples -- --ignored
```

`phone_voice_front_samples_replay_served_handler_bytes` regenerates in memory
and checks canonical bytes, the exact file inventory and every SHA256SUMS entry.
