-- A file is a row of chunks, so an append writes only its own bytes, a read
-- loads only the chunks it needs, and no file has to fit into one SQLite row.
CREATE TABLE object_chunks (
    object_id TEXT NOT NULL REFERENCES object_ids(id),
    start INTEGER NOT NULL,
    bytes BLOB NOT NULL,
    PRIMARY KEY (object_id, start)
);
INSERT INTO object_chunks(object_id, start, bytes)
    SELECT id, 0, payload FROM object_uploads WHERE length(payload) > 0;
INSERT INTO object_chunks(object_id, start, bytes)
    SELECT id, 0, payload FROM object_values WHERE length(payload) > 0;
ALTER TABLE object_uploads DROP COLUMN payload;
ALTER TABLE object_values DROP COLUMN payload;

-- Chunks outlive the move from object_uploads to object_values, so neither
-- table can own them. They go when the id becomes a tombstone.
CREATE TRIGGER object_chunks_gone AFTER UPDATE OF state ON object_ids WHEN NEW.state = 'gone'
BEGIN
    DELETE FROM object_chunks WHERE object_id = NEW.id;
END;

-- When the object expires, or NULL while a job reference is open.
ALTER TABLE object_values ADD COLUMN due_at INTEGER;
UPDATE object_values SET due_at = CASE
    WHEN EXISTS (SELECT 1 FROM object_job_references r
                 WHERE r.object_id = object_values.id AND r.ended_at IS NULL) THEN NULL
    ELSE coalesce(
        max(last_read, (SELECT max(r.ended_at) FROM object_job_references r
                        WHERE r.object_id = object_values.id)),
        committed_at) + 3600000
    END;
CREATE INDEX object_value_deadlines ON object_values(due_at);
