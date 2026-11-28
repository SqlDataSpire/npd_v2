-- 1. Run Orchestration Table
CREATE TABLE IF NOT EXISTS ingest_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    started_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP WITH TIME ZONE,
    status VARCHAR(32) DEFAULT 'STARTED', -- STARTED, COMPLETED, FAILED
    manifest_generated_at TIMESTAMP WITH TIME ZONE,
    manifest_etag VARCHAR(128),
    files_discovered INT DEFAULT 0,
    files_new INT DEFAULT 0,
    files_modified INT DEFAULT 0,
    files_unchanged INT DEFAULT 0,
    files_deprecated INT DEFAULT 0,
    error_message TEXT
);

-- 2. File Catalog & Drift Registry
CREATE TABLE IF NOT EXISTS file_catalog (
    file_key VARCHAR(128) PRIMARY KEY, -- e.g. '06-Practitioner.ndjson'
    first_seen_run_id VARCHAR(64) REFERENCES ingest_runs (run_id),
    last_seen_run_id VARCHAR(64) REFERENCES ingest_runs (run_id),
    current_status VARCHAR(32) DEFAULT 'ACTIVE', -- ACTIVE, DEPRECATED
    last_release_date DATE,
    current_etag VARCHAR(128),
    compression VARCHAR(16) DEFAULT 'zstd',
    compressed_bytes BIGINT,
    original_bytes BIGINT,
    last_s3_raw_path VARCHAR(256),
    last_updated TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 3. Distributed Work Queue (Pod Dispatcher)
CREATE TABLE IF NOT EXISTS work_queue (
    work_id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) REFERENCES ingest_runs (run_id),
    file_key VARCHAR(128) REFERENCES file_catalog (file_key),
    target_type VARCHAR(64), -- PRACTITIONER, ORGANIZATION, etc.
    s3_raw_path VARCHAR(256) NOT NULL,
    s3_curated_target VARCHAR(256) NOT NULL,
    status VARCHAR(32) DEFAULT 'PENDING', -- PENDING, IN_PROGRESS, COMPLETED, FAILED
    worker_pod VARCHAR(128),
    worker_node VARCHAR(128),
    retry_count INT DEFAULT 0,
    started_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_work_queue_status ON work_queue (status);