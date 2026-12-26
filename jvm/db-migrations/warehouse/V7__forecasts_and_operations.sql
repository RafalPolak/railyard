-- The newest forecast for every loaded wagon. All forecasts are in the lake (gold.wagon_eta).
CREATE TABLE mart.wagon_eta (
    as_of              timestamptz NOT NULL,
    wagon_no           text        NOT NULL,
    consignment_no     text        NOT NULL,
    destination_id     integer     NOT NULL,
    location_id        integer     NOT NULL,
    state              text        NOT NULL,
    train_uid          text,
    next_train_uid     text,
    next_departure_ts  timestamptz,
    changes            integer,
    eta_ts             timestamptz,
    planned_eta_ts     timestamptz,
    slack_min          bigint,
    confidence         text        NOT NULL CHECK (confidence IN ('HIGH', 'MEDIUM', 'LOW')),
    at_risk            boolean     NOT NULL,
    risk_reason        text,
    PRIMARY KEY (as_of, wagon_no)
);

-- Who has changed the past, why, and with what result (ry16). Rows are never deleted.
CREATE TABLE ops.reprocessing_log (
    run_id        text        PRIMARY KEY,
    domain        text        NOT NULL,
    mode          text        NOT NULL,
    date_from     date        NOT NULL,
    date_to       date        NOT NULL,
    reason        text        NOT NULL,
    status        text        NOT NULL
                  CHECK (status IN ('RUNNING', 'COMMITTED', 'NO_CHANGE', 'DRY_RUN', 'REJECTED', 'UNDONE', 'FAILED')),
    changes       jsonb, -- per table and day: rows before and after, added, removed
    snapshots     jsonb, -- per table: the snapshot before and after, for the way back
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz
);

-- What partners have received. The same package is never sent twice, whoever runs or retries what.
CREATE TABLE ops.delivery_ledger (
    partner       text        NOT NULL,
    package       text        NOT NULL,
    sha256        text        NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes    bigint      NOT NULL,
    remote_path   text        NOT NULL,
    delivered_at  timestamptz NOT NULL,
    run_id        text        NOT NULL,
    PRIMARY KEY (partner, package, sha256)
);
