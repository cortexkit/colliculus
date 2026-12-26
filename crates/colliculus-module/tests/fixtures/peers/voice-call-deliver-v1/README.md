# The words of a finished voice call

`voice.call_deliver` hands the complete text of a call over to Agent
Coordination, whose inbox delivers it to the Fonso. Only the module that held the
call's lease (`head_reader.grant` with the purpose `voice_front`) may call it, on
its own route and until 24 hours after the lease ended.

- After `"accepted": true` the module can delete its copy. The same request again
  answers `"duplicate": true` and delivers nothing twice.
- `text` has 1 to 80,000 bytes, `send_id` 1 to 128 printable ASCII characters.
  An unknown member is refused; `detail.field` names the wrong one.
- `notice_record` is optional and names the call's card in the chat. Its `writer`
  is the calling module.
- Every refusal in these files is final for that request. `unavailable`, or no
  answer at all, can be tried again.
- `wake-record.json` is what the app chat gets beside the delivered text: one
  notice of the family `voice_call`, and the pointer to the card.
- A module can rely on the operation where Agent Coordination provides
  `voice-call-delivery/v1`.

The files are the real operation's output, and tests compare them. The names in
them belong to nobody. Verify them with `sha256sum -c SHA256SUMS`, and record them
anew with:

```sh
UPDATE_VOICE_CALL_VECTORS=1 cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --bins -E 'test(voice_call_deliver)'
UPDATE_VOICE_CALL_VECTORS=1 cargo nextest run -p prefrontal-runtime-tests --test others -E 'test(voice_call_tests)'
```
