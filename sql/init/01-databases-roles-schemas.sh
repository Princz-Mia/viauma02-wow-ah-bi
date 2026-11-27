#!/bin/bash
# Creates the DWH database, the Dagster instance database, login roles and the layer schemas.
# Runs once, on the first start of an empty PostgreSQL volume.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE dagster     LOGIN PASSWORD '${DAGSTER_PG_PASSWORD}';
CREATE ROLE loader      LOGIN PASSWORD '${LOADER_PG_PASSWORD}';
CREATE ROLE transformer LOGIN PASSWORD '${TRANSFORMER_PG_PASSWORD}';
CREATE ROLE reporter    LOGIN PASSWORD '${REPORTER_PG_PASSWORD}';
CREATE DATABASE dagster OWNER dagster;
CREATE DATABASE wow_ah_bi;
SQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname wow_ah_bi <<'SQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON DATABASE wow_ah_bi FROM PUBLIC;
GRANT CONNECT ON DATABASE wow_ah_bi TO loader, transformer, reporter;
-- dlt creates helper schemas (e.g. raw_staging) next to its dataset.
GRANT CREATE ON DATABASE wow_ah_bi TO loader;
-- dbt snapshots and merges use temporary tables.
GRANT TEMPORARY ON DATABASE wow_ah_bi TO loader, transformer;

-- Layers written by the loader (dlt) and pipeline metadata.
CREATE SCHEMA raw AUTHORIZATION loader;
CREATE SCHEMA ops AUTHORIZATION loader;

-- Layers written by dbt.
CREATE SCHEMA staging      AUTHORIZATION transformer;
CREATE SCHEMA intermediate AUTHORIZATION transformer;
CREATE SCHEMA snapshots    AUTHORIZATION transformer;
CREATE SCHEMA marts        AUTHORIZATION transformer;
CREATE SCHEMA analytics    AUTHORIZATION transformer;

-- transformer reads raw and writes ops models; reporter reads only the presentation layers.
GRANT USAGE ON SCHEMA raw TO transformer;
GRANT USAGE, CREATE ON SCHEMA ops TO transformer;
GRANT USAGE ON SCHEMA marts, analytics, ops TO reporter;

ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA raw GRANT SELECT ON TABLES TO transformer;
ALTER DEFAULT PRIVILEGES FOR ROLE loader IN SCHEMA ops GRANT SELECT ON TABLES TO transformer, reporter;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA ops GRANT SELECT ON TABLES TO reporter;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA marts GRANT SELECT ON TABLES TO reporter;
ALTER DEFAULT PRIVILEGES FOR ROLE transformer IN SCHEMA analytics GRANT SELECT ON TABLES TO reporter;
SQL
