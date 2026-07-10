-- Runs once, automatically, the first time the postgres container starts
-- (docker-entrypoint-initdb.d convention). The default POSTGRES_DB env var
-- is used for Airflow's own metadata database; this script additionally
-- provisions the separate "curated" application database and loads its schema.
CREATE DATABASE curated OWNER datalake;
\c curated
\i /sql/init_curated.sql
