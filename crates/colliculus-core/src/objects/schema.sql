CREATE TABLE object_ids (
    id TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open', 'committed', 'gone')),
    received INTEGER NOT NULL
);
CREATE TABLE object_uploads (
    id TEXT PRIMARY KEY REFERENCES object_ids(id),
    facts TEXT NOT NULL,
    payload BLOB NOT NULL,
    idle_at INTEGER NOT NULL
);
CREATE TABLE object_values (
    id TEXT PRIMARY KEY REFERENCES object_ids(id),
    facts TEXT NOT NULL,
    payload BLOB NOT NULL,
    committed_at INTEGER NOT NULL,
    last_read INTEGER NOT NULL
);
CREATE TABLE object_job_references (
    object_id TEXT NOT NULL REFERENCES object_values(id) ON DELETE CASCADE,
    job_id TEXT NOT NULL,
    ended_at INTEGER,
    PRIMARY KEY (object_id, job_id)
);
CREATE INDEX object_upload_deadlines ON object_uploads(idle_at);
CREATE INDEX object_job_ids ON object_job_references(job_id);
