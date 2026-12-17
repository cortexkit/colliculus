ALTER TABLE usage_entries ADD COLUMN written_at_ms INTEGER NOT NULL DEFAULT 0;

DROP TRIGGER usage_entries_no_update;
UPDATE usage_entries SET written_at_ms = COALESCE(
    CASE WHEN json_valid(CAST(bytes AS TEXT)) THEN
        CASE
            WHEN typeof(json_extract(CAST(bytes AS TEXT), '$.finished_at_ms')) = 'integer'
                AND json_extract(CAST(bytes AS TEXT), '$.finished_at_ms') >= 0
            THEN json_extract(CAST(bytes AS TEXT), '$.finished_at_ms')
            WHEN typeof(json_extract(CAST(bytes AS TEXT), '$.started_at_ms')) = 'integer'
                AND json_extract(CAST(bytes AS TEXT), '$.started_at_ms') >= 0
            THEN json_extract(CAST(bytes AS TEXT), '$.started_at_ms')
        END
    END,
    CAST(round(unixepoch('subsec') * 1000) AS INTEGER)
);
CREATE TRIGGER usage_entries_no_update BEFORE UPDATE ON usage_entries
BEGIN SELECT RAISE(ABORT, 'usage entries are immutable'); END;

CREATE TABLE usage_retention (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    last_pruned_at_ms INTEGER,
    cutoff_ms INTEGER
);
INSERT INTO usage_retention(id) VALUES (1);

CREATE INDEX usage_entries_write_time ON usage_entries(written_at_ms);

-- The prune supplies a cutoff only within its delete transaction.
DROP TRIGGER usage_entries_no_delete;
CREATE TRIGGER usage_entries_no_delete BEFORE DELETE ON usage_entries
WHEN NOT COALESCE(OLD.written_at_ms < (SELECT cutoff_ms FROM usage_retention WHERE id=1), 0)
BEGIN SELECT RAISE(ABORT, 'usage entries are immutable'); END;
