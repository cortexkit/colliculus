-- The jobs that a provider has accepted, with what it takes to ask about them
-- after a restart. A job without a row here was never accepted, or its provider
-- can't be asked. A row goes with its job.
CREATE TABLE vendor_jobs (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    reference TEXT NOT NULL,
    url TEXT NOT NULL,
    admission TEXT NOT NULL,
    started_at_ms INTEGER NOT NULL
);
