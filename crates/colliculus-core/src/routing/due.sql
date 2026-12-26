-- Whether an admission is released, and when something is next due for it.
-- SQLite derives both from the record, so they change with every write of it,
-- fill themselves for the rows that are already there, and stay right even
-- when a version that doesn't know them writes a row.
-- A released admission waits only for its finish. An open one waits for the
-- first of its expiry, its renewal and its waiting reports.
ALTER TABLE routing_admissions ADD COLUMN released INTEGER GENERATED ALWAYS AS (
    CASE WHEN json_valid(state) THEN json_extract(state, '$.finish') IS NOT NULL END
) VIRTUAL;
ALTER TABLE routing_admissions ADD COLUMN due_ms INTEGER GENERATED ALWAYS AS (
    CASE released
    WHEN 1 THEN json_extract(state, '$.finish_due_ms')
    WHEN 0 THEN min(
        CASE WHEN json_extract(state, '$.started')
            THEN json_extract(state, '$.answer.pin.lease_valid_until_ms')
            ELSE json_extract(state, '$.answer.pin.admission_valid_until_ms')
        END,
        ifnull(json_extract(state, '$.renew_at_ms'), 9223372036854775807),
        ifnull(json_extract(state, '$.waiting_due_ms'), 9223372036854775807)
    )
    END
) VIRTUAL;
CREATE INDEX routing_admissions_open ON routing_admissions(released, admission_id, job_id);
CREATE INDEX routing_admissions_due ON routing_admissions(due_ms);
