-- What this computer has learned about each engine. `proven` stays 1 from the
-- first job that ended with a result. `unreadable_in` is the version of Voice
-- and Media that couldn't read a reply of an engine without any result so far, and
-- `off_until` the second at which that version tries the engine again.
-- An engine without a row was never tried.
CREATE TABLE engine_trials (
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    proven INTEGER NOT NULL DEFAULT 0,
    unreadable_in TEXT,
    off_until INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(provider, model)
);
-- Engines that already worked here, as far as the usage entries still say so.
INSERT OR IGNORE INTO engine_trials(provider, model, proven)
    SELECT json_extract(record, '$.provider'), json_extract(record, '$.model'), 1
    FROM (
        SELECT CASE WHEN json_valid(CAST(bytes AS TEXT)) THEN CAST(bytes AS TEXT) END AS record
        FROM usage_entries
    )
    WHERE json_extract(record, '$.status') IN ('done', 'ended');
