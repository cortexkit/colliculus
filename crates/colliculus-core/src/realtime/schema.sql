CREATE TABLE realtime_records (
    kind TEXT NOT NULL CHECK(kind IN ('stream', 'call')),
    principal TEXT NOT NULL,
    work_id TEXT NOT NULL,
    record_id TEXT NOT NULL UNIQUE,
    body BLOB NOT NULL,
    PRIMARY KEY(kind, principal, work_id)
);
CREATE TABLE realtime_ended_calls (
    principal TEXT NOT NULL,
    call_id TEXT NOT NULL,
    answer BLOB NOT NULL,
    ended_at_ms INTEGER NOT NULL,
    PRIMARY KEY(principal, call_id)
);
CREATE TABLE realtime_key (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    bytes BLOB NOT NULL CHECK(length(bytes) = 32)
);
