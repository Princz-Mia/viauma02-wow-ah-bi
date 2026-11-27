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

sed 's/{database}/wow_ah_bi/g' /docker-entrypoint-initdb.d/warehouse-schemas.sql.tmpl \
    | psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname wow_ah_bi
