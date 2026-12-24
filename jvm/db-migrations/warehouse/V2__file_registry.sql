-- Every file that was ever received. The content hash identifies a file, not its name or date,
-- so the same bytes sent twice are recognised (idempotent receiver).
CREATE TABLE ops.file_registry (
    file_id       bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sha256        text        NOT NULL UNIQUE CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    source        text        NOT NULL,
    remote_path   text        NOT NULL,
    size_bytes    bigint      NOT NULL CHECK (size_bytes >= 0),
    landing_uri   text        NOT NULL,
    domain        text,
    status        text        NOT NULL
                  CHECK (status IN ('RECEIVED', 'CLASSIFIED', 'PARSED', 'QUARANTINED', 'DUPLICATE')),
    received_at   timestamptz NOT NULL,
    processed_at  timestamptz,
    dag_id        text        NOT NULL,
    run_id        text        NOT NULL
);

CREATE INDEX file_registry_source_path ON ops.file_registry (source, remote_path, received_at DESC);
CREATE INDEX file_registry_pending ON ops.file_registry (status) WHERE status IN ('RECEIVED', 'CLASSIFIED');
