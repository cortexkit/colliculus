CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    client_job_id TEXT NOT NULL,
    request TEXT NOT NULL,
    engine TEXT NOT NULL,
    decoded_duration_ms INTEGER,
    accepted_at_ms INTEGER NOT NULL,
    deadline_at_ms INTEGER,
    status TEXT NOT NULL CHECK(status IN ('queued','running','done','failed','cancelled')),
    lane_slot TEXT,
    failure TEXT,
    output TEXT,
    ended_at_ms INTEGER,
    admission TEXT,
    objects_linked INTEGER NOT NULL DEFAULT 0,
    objects_ended INTEGER NOT NULL DEFAULT 0,
    UNIQUE(principal, client_job_id)
);
CREATE INDEX jobs_waiting ON jobs(status, accepted_at_ms);
CREATE TABLE job_provider_sends (
    provider TEXT NOT NULL,
    sent_at_ms INTEGER NOT NULL
);
CREATE INDEX job_send_window ON job_provider_sends(provider, sent_at_ms);
