-- Run after migration as owner on control_plane, with the trusted application
-- schema first on search_path. Provision the unprivileged login separately.
DO $verify$
BEGIN
    IF current_database() <> 'control_plane' OR current_schema() IS NULL
       OR NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname='atlas_export_worker'
                      AND NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb
                      AND NOT rolreplication AND NOT rolbypassrls)
       OR pg_catalog.has_database_privilege('atlas_export_worker', 'warehouse', 'CONNECT')
       OR pg_catalog.has_table_privilege('atlas_export_worker','account_sessions','SELECT')
       OR pg_catalog.has_table_privilege('atlas_export_worker','audit_traces','UPDATE')
    THEN
        RAISE EXCEPTION 'Check the export worker role and database isolation first';
    END IF;
    EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO atlas_export_worker', current_schema());
END
$verify$;

GRANT SELECT ON domains, data_assets, asset_bindings, semantic_metrics,
    rbac_policies, access_cases, asset_quality_snapshots,
    monthly_reports, report_editions, account_authorities TO atlas_export_worker;
-- PostgreSQL row locks require UPDATE privilege on at least one column.
GRANT UPDATE (updated_at) ON domains TO atlas_export_worker;
GRANT UPDATE (version) ON monthly_reports, account_authorities TO atlas_export_worker;

GRANT SELECT, UPDATE ON async_jobs, outbox_events, report_exports, export_retention
    TO atlas_export_worker;
GRANT SELECT, INSERT, DELETE ON export_parts TO atlas_export_worker;
GRANT INSERT ON job_effects, inbox_notices, audit_traces TO atlas_export_worker;
