-- Raw layer: typed snapshot rows loaded by dlt from the landing Parquet files. Idempotent; applied by the
-- loader role before every raw load. The two large snapshot tables are range-partitioned by UTC day of
-- snapshot time, so retention is a cheap DROP of whole partitions (created on demand by the loader).

CREATE TABLE IF NOT EXISTS raw.realm_auctions (
    snapshot_id        text        NOT NULL,
    source_system      text        NOT NULL,  -- live | archive
    snapshot_ts        timestamptz NOT NULL,  -- Last-Modified of the snapshot
    connected_realm_id integer     NOT NULL,
    auction_id         bigint      NOT NULL,
    item_id            integer     NOT NULL,
    item_context       integer,
    bonus_lists        text,                  -- JSON array as received
    modifiers          text,                  -- JSON array as received
    pet_species_id     integer,
    pet_level          integer,
    pet_quality_id     integer,
    pet_breed_id       integer,
    buyout             bigint,                -- copper, whole listing
    bid                bigint,                -- copper
    quantity           integer     NOT NULL,
    time_left          text,
    fetched_at         timestamptz,
    _dlt_load_id       text
) PARTITION BY RANGE (snapshot_ts);

CREATE INDEX IF NOT EXISTS realm_auctions_snapshot_ts ON raw.realm_auctions (snapshot_ts, connected_realm_id);

CREATE TABLE IF NOT EXISTS raw.commodity_auctions (
    snapshot_id   text        NOT NULL,
    source_system text        NOT NULL,
    snapshot_ts   timestamptz NOT NULL,
    auction_id    bigint      NOT NULL,
    item_id       integer     NOT NULL,
    quantity      integer     NOT NULL,
    unit_price    bigint,                     -- copper per unit
    time_left     text,
    fetched_at    timestamptz,
    _dlt_load_id  text
) PARTITION BY RANGE (snapshot_ts);

CREATE INDEX IF NOT EXISTS commodity_auctions_snapshot_ts ON raw.commodity_auctions (snapshot_ts);

CREATE TABLE IF NOT EXISTS raw.token_price (
    snapshot_id   text        NOT NULL,
    source_system text        NOT NULL,
    snapshot_ts   timestamptz NOT NULL,       -- last_updated_timestamp of the token index
    price         bigint      NOT NULL,       -- copper
    fetched_at    timestamptz,
    _dlt_load_id  text
);

CREATE INDEX IF NOT EXISTS token_price_snapshot_ts ON raw.token_price (snapshot_ts);

-- One row per loaded snapshot: provenance, row count and origin checksum. Drives dedup and coverage.
CREATE TABLE IF NOT EXISTS raw.snapshots (
    snapshot_id        text        NOT NULL,
    source             text        NOT NULL,
    source_system      text        NOT NULL,
    snapshot_ts        timestamptz NOT NULL,
    fetched_at         timestamptz,
    connected_realm_id integer,
    dataset            text        NOT NULL,
    row_count          bigint      NOT NULL,
    origin             text,
    origin_sha256      text,
    body_bytes         bigint,
    _dlt_load_id       text
);

CREATE INDEX IF NOT EXISTS snapshots_snapshot_ts ON raw.snapshots (snapshot_ts);
CREATE INDEX IF NOT EXISTS snapshots_snapshot_id ON raw.snapshots (snapshot_id);
