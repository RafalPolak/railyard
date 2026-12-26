-- The operator's legacy fleet database, as far as we may read it. The simulator creates it like this.
--
-- * updated_at is set by the database on every write, so it orders changes by when they were made.
--   A transaction that is still open can commit rows with an updated_at in the past.
-- * wagon is overwritten in place: a value that changes twice between two looks is seen once.
-- * wagon_keeper and maintenance_status only grow: each row starts a period that ends with the next row.
-- * Rows really disappear. Nothing in the database says that they were there.
CREATE SCHEMA IF NOT EXISTS tms;

CREATE TABLE IF NOT EXISTS tms.wagon (
    wagon_no    varchar(12)   PRIMARY KEY,
    type_code   varchar(10)   NOT NULL,
    payload_t   numeric(5, 1) NOT NULL,
    changed_at  timestamp with time zone NOT NULL, -- since when these values are true
    updated_at  timestamp with time zone NOT NULL
);

CREATE TABLE IF NOT EXISTS tms.wagon_keeper (
    wagon_no    varchar(12)   NOT NULL,
    since       timestamp with time zone NOT NULL,
    keeper_code varchar(2)    NOT NULL,
    updated_at  timestamp with time zone NOT NULL,
    PRIMARY KEY (wagon_no, since)
);

CREATE TABLE IF NOT EXISTS tms.maintenance_status (
    wagon_no    varchar(12)   NOT NULL,
    since       timestamp with time zone NOT NULL,
    status      varchar(10)   NOT NULL, -- OK or IN_REPAIR
    updated_at  timestamp with time zone NOT NULL,
    PRIMARY KEY (wagon_no, since)
);

-- The consignment note: where a loaded wagon has to go. Written when the customer hands the wagon over, never changed.
CREATE TABLE IF NOT EXISTS tms.consignment (
    consignment_no    varchar(12) PRIMARY KEY,
    wagon_no          varchar(12) NOT NULL,
    origin_code       varchar(7)  NOT NULL, -- TAF location codes
    destination_code  varchar(7)  NOT NULL,
    released_at       timestamp with time zone NOT NULL,
    updated_at        timestamp with time zone NOT NULL
);
