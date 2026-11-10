CREATE TABLE usage_attempts (
    job_id TEXT PRIMARY KEY,
    attempt INTEGER NOT NULL CHECK(attempt > 0),
    record_id TEXT NOT NULL UNIQUE,
    template BLOB NOT NULL
);
CREATE TABLE usage_entries (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    record_id TEXT UNIQUE,
    bytes BLOB NOT NULL
);
CREATE TABLE usage_watermark (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    through_seq INTEGER NOT NULL CHECK(through_seq >= 0)
);
INSERT INTO usage_watermark VALUES (1, 0);
CREATE TRIGGER usage_entries_no_update BEFORE UPDATE ON usage_entries
BEGIN SELECT RAISE(ABORT, 'usage entries are immutable'); END;
CREATE TRIGGER usage_entries_no_delete BEFORE DELETE ON usage_entries
BEGIN SELECT RAISE(ABORT, 'usage entries are immutable'); END;
