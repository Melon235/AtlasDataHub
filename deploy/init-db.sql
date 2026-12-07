-- =============================================================================
-- AtlasDataHub Shared PostgreSQL 17.8 Multi-Database Initialization Script
-- Databases: control_plane | warehouse | dagster | atlasrag
-- Security:
--   * control_plane: enables pg_trgm for governance & semantic catalog search
--   * warehouse:     enables pgcrypto for write-time derived-table masking,
--                    creates strictly read-only role warehouse_ro with forced
--                    statement_timeout = '5000ms' and read-only transactions
-- =============================================================================

\set ON_ERROR_STOP on

-- 1. Create the 4 isolated logical databases
SELECT 'CREATE DATABASE control_plane'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'control_plane')\gexec

SELECT 'CREATE DATABASE warehouse'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'warehouse')\gexec

SELECT 'CREATE DATABASE dagster'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dagster')\gexec

SELECT 'CREATE DATABASE atlasrag'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'atlasrag')\gexec

-- 2. Create strictly read-only role warehouse_ro with hard timeout circuit breakers
\getenv warehouse_ro_pwd WAREHOUSE_RO_PASSWORD
SELECT format(
    'CREATE ROLE warehouse_ro WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION',
    COALESCE(NULLIF(:'warehouse_ro_pwd', ''), 'warehouse_ro_local_dev_only')
)
WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'warehouse_ro')\gexec

ALTER ROLE warehouse_ro NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION;
ALTER ROLE warehouse_ro SET statement_timeout = '5000ms';
ALTER ROLE warehouse_ro SET lock_timeout = '2000ms';
ALTER ROLE warehouse_ro SET idle_in_transaction_session_timeout = '10000ms';
ALTER ROLE warehouse_ro SET default_transaction_read_only = on;

-- Defense-in-depth: block warehouse_ro from connecting to non-warehouse databases
REVOKE CONNECT ON DATABASE control_plane FROM PUBLIC, warehouse_ro;
REVOKE CONNECT ON DATABASE dagster FROM PUBLIC, warehouse_ro;
REVOKE CONNECT ON DATABASE atlasrag FROM PUBLIC, warehouse_ro;
REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
GRANT CONNECT ON DATABASE warehouse TO warehouse_ro;

-- 3. Configure control_plane database extensions
\connect control_plane
CREATE EXTENSION IF NOT EXISTS pg_trgm;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- 4. Configure warehouse database extensions, raw/derived schema split, and read-only grants
\connect warehouse
CREATE EXTENSION IF NOT EXISTS pgcrypto;
-- Protect bound writer key material in regular and error statement logs.
ALTER DATABASE warehouse SET log_parameter_max_length = 0;
ALTER DATABASE warehouse SET log_parameter_max_length_on_error = 0;

-- raw_restricted holds unmasked landing data; warehouse_ro has ZERO access here (SEC-09)
CREATE SCHEMA IF NOT EXISTS raw_restricted;
REVOKE ALL ON SCHEMA raw_restricted FROM PUBLIC, warehouse_ro;

CREATE SCHEMA IF NOT EXISTS staging_derived;
REVOKE ALL ON SCHEMA staging_derived FROM PUBLIC, warehouse_ro;

-- derived holds pgcrypto-masked materialized analytical tables exposed to PolicyCompiler
CREATE SCHEMA IF NOT EXISTS derived;
REVOKE CREATE ON SCHEMA public FROM PUBLIC, warehouse_ro;
REVOKE ALL ON SCHEMA derived FROM PUBLIC;

GRANT USAGE ON SCHEMA public, derived TO warehouse_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public, derived TO warehouse_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA public, derived GRANT SELECT ON TABLES TO warehouse_ro;
