-- Data Black Box - read-only PostgreSQL role for Grafana (owner: Menna)
--
-- Run once as the database owner (POSTGRES_USER of the project container, e.g. shahd):
--
--   psql -v reader_password="'choose-a-strong-password'" \
--        -v owner_role=shahd \
--        -d bronze_db_incident_it_20261201 -f 010_grafana_reader.sql
--
-- Grafana then connects as grafana_reader and can only SELECT.
--
-- Why the default privileges matter: Arwa's ETL publishes Silver/Gold through
-- an atomic swap (staging table -> rename), so every publish creates NEW
-- tables. A plain GRANT on today's tables would be lost after the next ETL run.
-- ALTER DEFAULT PRIVILEGES makes every future table created by the owner role
-- readable by grafana_reader automatically.

\set ON_ERROR_STOP on

SELECT format('CREATE ROLE grafana_reader LOGIN PASSWORD %s', :'reader_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader')
\gexec

SELECT format('ALTER ROLE grafana_reader WITH LOGIN PASSWORD %s', :'reader_password')
\gexec

ALTER ROLE grafana_reader SET default_transaction_read_only = on;
ALTER ROLE grafana_reader SET statement_timeout = '30s';

SELECT format('GRANT CONNECT ON DATABASE %I TO grafana_reader', current_database())
\gexec

DO $$
DECLARE s text;
BEGIN
    FOREACH s IN ARRAY ARRAY['bronze', 'silver', 'gold', 'obs'] LOOP
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = s) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO grafana_reader', s);
            EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO grafana_reader', s);
        END IF;
    END LOOP;
END $$;

-- Future tables created by the owner role in ANY schema (including etl_staging,
-- where the ETL creates the tables it later moves into silver/gold).
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I GRANT SELECT ON TABLES TO grafana_reader',
              :'owner_role')
\gexec

-- Schemas that do not exist yet (fresh database): grant USAGE when they appear.
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I GRANT USAGE ON SCHEMAS TO grafana_reader',
              :'owner_role')
\gexec

