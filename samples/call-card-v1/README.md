# The record behind a call's card

When a call with a Fonso ends, Voice and Media sends the Fonso the call's
transcript as a message. Just before that it writes a display record under the
same send id, so an app can draw a card in the chat ("Call · 6 min") that opens
the whole conversation. These files hold those `display.write` requests, as the
end of a call produced them, and the `tool.views` answer that describes the
record. They are indented for reading; nothing else is changed.

The record's view is `call:1`, which a reader sees as `nv1:colliculus:call:1`.
Its data:

| Member | Meaning |
|---|---|
| `call_id` | The caller's id of the call. |
| `started_at_ms` | When the call began, in UTC milliseconds, as in its usage record. |
| `duration_ms` | From there to the end in the usage record. |
| `camera` | `true` when the camera was on, `false` when it certainly was not. Left out when unknown. |
| `lines` | What was said, in the order it was spoken: `{"who": "person" or "fonso", "text": "…"}`. `fonso` is what the voice said. |
| `omitted_lines` | How many lines at the beginning are missing; 0 when none are. |
| `passed_on` | The send ids of the messages this call passed on to the Fonso, in order. Each such message has its own `hand_off:1` record under that id. |

- A call in which nothing was said leaves neither message nor record.
- A record holds at most 16 KiB. When more was said, whole lines are left out
  from the beginning. If the last line alone is too long, it is cut and ends
  with "…".
- When Voice and Media restarts during a GPT-Live call, what was said is lost.
  The record then has no `lines`, `omitted_lines` is 0 and `passed_on` is empty.
- The write may fail or be late; the message is sent anyway, and has no card.

Files:

- `display_write_gpt_live_camera.json`: a GPT-Live call with the camera on. A
  question that a quick lookup answered is in `lines` only as it was spoken; the
  request that was passed on is named in `passed_on`.
- `display_write_gemini_no_camera.json`: a Gemini Live call whose final usage
  counts no pictures.
- `display_write_long_call.json`: a GPT-Live call of 400 lines, whose beginning
  is left out, and whose phone did not say whether the camera was on.
- `tool_views.json`: the request for the view, and the answer. Its templates are
  for apps that don't draw their own card for this view.

The calls ran through the production request handler and call driver, with a fake
runner, vendor and display server. All ids are invented; no network or real
credential is used.

Regenerate after an intentional change:

```sh
COLLICULUS_REGENERATE_CALL_CARD_SAMPLES=1 cargo test --locked -p colliculus-module --all-features --test samples call_card
```

Without the environment variable, `call_card_samples_replay_the_records_of_ended_calls`
checks the exact bytes, the complete file inventory and every SHA256SUMS entry.
