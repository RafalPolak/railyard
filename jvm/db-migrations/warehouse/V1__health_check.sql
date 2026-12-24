-- Results of ry01_signal_check: one row per system and DAG run.
CREATE TABLE ops.health_check (
    run_id      text        NOT NULL,
    system      text        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('UP', 'DOWN', 'SKIPPED')),
    detail      text        NOT NULL,
    latency_ms  integer     CHECK (latency_ms >= 0),
    checked_at  timestamptz NOT NULL,
    PRIMARY KEY (run_id, system)
);

CREATE INDEX health_check_system_time ON ops.health_check (system, checked_at DESC);
