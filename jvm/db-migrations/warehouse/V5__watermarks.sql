-- How far an incremental pipeline has read. Written only after everything behind the reading has worked, so
-- after a failure the next run reads the same again. (Not an Airflow Variable: this is data, with a history.)
CREATE TABLE ops.watermarks (
    pipeline    text        PRIMARY KEY,
    value       jsonb       NOT NULL,
    updated_at  timestamptz NOT NULL,
    run_id      text        NOT NULL
);
