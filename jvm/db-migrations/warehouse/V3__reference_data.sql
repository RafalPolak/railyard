-- Master data, loaded by ry02_reference_data. Rows are never deleted, because history refers to them:
-- what disappears from the registry becomes inactive.
CREATE SCHEMA ref;

CREATE TABLE ref.locations (
    location_id            integer     PRIMARY KEY,
    name                   text        NOT NULL,
    country                char(2)     NOT NULL,
    kind                   text        NOT NULL CHECK (kind IN ('YARD', 'TERMINAL', 'BORDER', 'JUNCTION')),
    timezone               text        NOT NULL,
    latitude               double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude              double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    classification_tracks  integer     CHECK (classification_tracks > 0),
    active                 boolean     NOT NULL,
    updated_at             timestamptz NOT NULL
);

-- No foreign key to ref.locations: the tables load in parallel, each in its own transaction.
-- ry02 checks the reference afterwards and does not release the data if it is broken.
CREATE TABLE ref.location_xref (
    code_system  text        NOT NULL CHECK (code_system IN ('TAF', 'TIPLOC', 'PARTNER_B')),
    code         text        NOT NULL,
    location_id  integer     NOT NULL,
    active       boolean     NOT NULL,
    updated_at   timestamptz NOT NULL,
    PRIMARY KEY (code_system, code)
);

CREATE TABLE ref.wagon_types (
    type_code    text          PRIMARY KEY,
    description  text          NOT NULL,
    tare_t       numeric(5, 1) NOT NULL CHECK (tare_t > 0),
    payload_t    numeric(5, 1) NOT NULL CHECK (payload_t > 0),
    length_m     numeric(5, 2) NOT NULL CHECK (length_m > 0),
    active       boolean       NOT NULL,
    updated_at   timestamptz   NOT NULL
);

CREATE TABLE ref.railway_undertakings (
    ru_code     char(2)     PRIMARY KEY,
    name        text        NOT NULL,
    country     char(2)     NOT NULL,
    active      boolean     NOT NULL,
    updated_at  timestamptz NOT NULL
);

CREATE TABLE ref.delay_codes (
    cause_code         char(2)     PRIMARY KEY,
    cause_group        text        NOT NULL,
    description        text        NOT NULL,
    responsible_party  text        NOT NULL CHECK (responsible_party IN ('IM', 'RU', 'EXTERNAL')),
    active             boolean     NOT NULL,
    updated_at         timestamptz NOT NULL
);
