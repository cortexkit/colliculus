-- What the scheduler needs of a job, beside its request, which can hold
-- megabytes. SQLite derives these from the stored records, so they fill
-- themselves for the rows that are already there, and stay right even when a
-- version that doesn't know them writes a row.
ALTER TABLE jobs ADD COLUMN kind TEXT GENERATED ALWAYS AS (
    CASE WHEN json_valid(request) THEN json_extract(request, '$.kind') END
) VIRTUAL;
ALTER TABLE jobs ADD COLUMN model TEXT GENERATED ALWAYS AS (
    CASE WHEN json_valid(request) THEN json_extract(request, '$.model') END
) VIRTUAL;
-- The provider the job was admitted under. A local or tool job keeps no
-- admission in its row, so it has the provider of its engine.
ALTER TABLE jobs ADD COLUMN account_provider TEXT GENERATED ALWAYS AS (
    coalesce(
        CASE WHEN json_valid(admission) THEN json_extract(admission, '$.account.provider') END,
        CASE WHEN json_valid(engine) THEN json_extract(engine, '$.provider') END
    )
) VIRTUAL;
ALTER TABLE jobs ADD COLUMN local INTEGER GENERATED ALWAYS AS (
    CASE WHEN json_valid(engine) THEN json_extract(engine, '$.local') END
) VIRTUAL;
-- Each of these holds everything that its queries read. In the table itself,
-- SQLite would have to walk through the whole request to reach the columns
-- that are stored after it.
DROP INDEX jobs_live;
CREATE INDEX jobs_lane ON jobs(
    status, id, kind, model, account_provider, local,
    lane_slot, origin, decoded_duration_ms, deadline_at_ms
) WHERE status IN ('queued','running');
CREATE INDEX jobs_status ON jobs(id, principal, status, failure);
