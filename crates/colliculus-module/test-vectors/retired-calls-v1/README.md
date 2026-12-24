# Stored calls of the retired protocol

`records.json` holds the rows that the last version with `openai_realtime` calls
and phone dictation wrote to `media.sqlite`: `realtime_records`,
`realtime_ended_calls` and `usage_entries`, with their JSON bodies decoded. That
version ran four calls against invented routing, runner and vendor fakes: a voice
call and a dictation call that ended, and one of each that was still running. The
ended voice call still had a quick-question session to end.

The bodies are as that version wrote them, except that the token references were
replaced with placeholders. All ids are invented. The version that wrote them is
gone, so the file can't be generated again and must not be edited.
