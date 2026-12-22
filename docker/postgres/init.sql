-- Runs once, the first time the Postgres volume is created.
-- One Postgres server, two databases:
--   airflow   -> Airflow's own metadata
--   warehouse -> the destination dbt loads into
CREATE USER airflow WITH PASSWORD 'airflow';
CREATE DATABASE airflow OWNER airflow;

CREATE USER dbt WITH PASSWORD 'dbt';
CREATE DATABASE warehouse OWNER dbt;
