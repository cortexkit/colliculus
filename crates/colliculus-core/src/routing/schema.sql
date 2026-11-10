CREATE TABLE routing_admissions (
    admission_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL
);
