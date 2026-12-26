-- Copies of the gold tables for dashboards. The lake is the truth: every row here can be exported again.
CREATE SCHEMA mart;

CREATE TABLE mart.yard_dwell_daily (
    location_id            integer NOT NULL,
    day                    date    NOT NULL,
    wagons_in              bigint  NOT NULL,
    wagons_out             bigint  NOT NULL,
    stock_start            bigint  NOT NULL,
    stock_end              bigint  NOT NULL,
    dwell_p50_h            double precision,
    dwell_p90_h            double precision,
    peak_humped_per_hour   bigint  NOT NULL,
    bad_orders             bigint  NOT NULL,
    inferred               bigint  NOT NULL,
    PRIMARY KEY (day, location_id)
);

CREATE TABLE mart.yard_track_occupancy_hourly (
    location_id  integer          NOT NULL,
    track        integer          NOT NULL,
    hour_utc     timestamptz      NOT NULL,
    wagons_avg   double precision NOT NULL,
    wagons_in    bigint           NOT NULL,
    PRIMARY KEY (hour_utc, location_id, track)
);

-- No primary key: the company can be unknown.
CREATE TABLE mart.train_otp_daily (
    service_date    date    NOT NULL,
    ru_code         text,
    origin_id       integer NOT NULL,
    terminus_id     integer NOT NULL,
    planned         bigint  NOT NULL,
    ran             bigint  NOT NULL,
    cancelled       bigint  NOT NULL,
    on_time_5       bigint  NOT NULL,
    on_time_15      bigint  NOT NULL,
    mean_delay_min  double precision,
    p90_delay_min   double precision
);
CREATE INDEX train_otp_daily_date ON mart.train_otp_daily (service_date);

CREATE TABLE mart.delay_cause (
    train_uid          text             NOT NULL,
    service_date       date             NOT NULL,
    location_id        integer          NOT NULL,
    kind               text             NOT NULL CHECK (kind IN ('PRIMARY', 'SECONDARY')),
    cause_code         text             NOT NULL,
    cause_group        text             NOT NULL,
    responsible_party  text             NOT NULL,
    culprit_train_uid  text,
    seconds            double precision NOT NULL,
    train_gained_s     bigint           NOT NULL,
    bad_weather        boolean
);
CREATE INDEX delay_cause_date ON mart.delay_cause (service_date);

CREATE TABLE mart.delay_attribution_daily (
    service_date         date             NOT NULL,
    kind                 text             NOT NULL,
    cause_group          text             NOT NULL,
    responsible_party    text             NOT NULL,
    minutes              double precision NOT NULL,
    bad_weather_minutes  double precision NOT NULL,
    trains               bigint           NOT NULL,
    PRIMARY KEY (service_date, kind, cause_group, responsible_party)
);

-- What the sentinel (ry15) thinks of the data, one row per question and run. Its inputs are the tables in ops, so
-- unlike the others this one has no original in the lake.
CREATE TABLE mart.dq_scorecard (
    checked_at  timestamptz NOT NULL,
    kind        text        NOT NULL CHECK (kind IN ('freshness', 'volume', 'quarantine', 'quality', 'runs')),
    subject     text        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('OK', 'WARN', 'CRITICAL', 'UNKNOWN')),
    observed    text        NOT NULL,
    expected    text        NOT NULL,
    run_id      text        NOT NULL,
    PRIMARY KEY (kind, subject, checked_at)
);

-- What somebody has already been told about. A row disappears when the trouble is over.
CREATE TABLE ops.alert_state (
    kind        text        NOT NULL,
    subject     text        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('WARN', 'CRITICAL')),
    alerted_at  timestamptz NOT NULL,
    run_id      text        NOT NULL,
    PRIMARY KEY (kind, subject)
);
