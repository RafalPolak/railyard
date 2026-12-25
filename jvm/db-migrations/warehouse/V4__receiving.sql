-- Receiving and classifying files (ry04 to ry08).

ALTER TABLE ops.file_registry
    ADD COLUMN format          text,
    ADD COLUMN schema_version  text,
    DROP CONSTRAINT file_registry_status_check,
    -- No DUPLICATE: a hash has one row here. That it came again is a fact about a delivery, see below.
    ADD CONSTRAINT file_registry_status_check
        CHECK (status IN ('RECEIVED', 'CLASSIFIED', 'PARSED', 'QUARANTINED'));

-- Every delivery, also of a file we already have. The next listing is compared with this table, so that
-- nothing is downloaded twice, even from a server where we may not move or delete files.
CREATE TABLE ops.file_receipt (
    source       text        NOT NULL,
    remote_path  text        NOT NULL,
    size_bytes   bigint      NOT NULL,
    modified_at  timestamptz NOT NULL,
    sha256       text        NOT NULL REFERENCES ops.file_registry (sha256),
    duplicate    boolean     NOT NULL,
    received_at  timestamptz NOT NULL,
    run_id       text        NOT NULL,
    PRIMARY KEY (source, remote_path, size_bytes, modified_at)
);

-- Why a file was refused as a whole. Single bad records are in bronze.*_rejects.
CREATE TABLE ops.quarantine_file (
    sha256          text        PRIMARY KEY REFERENCES ops.file_registry (sha256),
    reason          text        NOT NULL,
    detail          text        NOT NULL,
    quarantine_uri  text        NOT NULL,
    quarantined_at  timestamptz NOT NULL,
    dag_id          text        NOT NULL,
    run_id          text        NOT NULL
);

-- One row per started job container.
CREATE TABLE ops.job_runs (
    job_run_id   text        PRIMARY KEY, -- dag/run/task/try
    job          text        NOT NULL,
    exit_code    integer     NOT NULL,
    rows_in      bigint,
    rows_out     bigint,
    rows_rejected bigint,
    duration_ms  bigint,
    result       jsonb,
    finished_at  timestamptz NOT NULL
);

CREATE TABLE ops.dq_results (
    job_run_id  text        NOT NULL REFERENCES ops.job_runs (job_run_id),
    dataset     text        NOT NULL,
    check_name  text        NOT NULL,
    severity    text        NOT NULL CHECK (severity IN ('BLOCKING', 'WARN', 'INFO')),
    passed      boolean     NOT NULL,
    observed    text        NOT NULL,
    expected    text        NOT NULL,
    checked_at  timestamptz NOT NULL,
    PRIMARY KEY (job_run_id, dataset, check_name)
);

CREATE INDEX dq_results_failed ON ops.dq_results (dataset, checked_at DESC) WHERE NOT passed;
