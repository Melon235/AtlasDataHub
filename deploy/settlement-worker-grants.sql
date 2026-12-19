-- Provision the login separately. Run as owner on control_plane after 0012.
-- The trusted application schema must be first on search_path.
DO $verify$
BEGIN
    IF current_database() <> 'control_plane' OR current_schema() IS NULL
       OR NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname='atlas_settlement_worker'
                      AND NOT rolsuper AND NOT rolcreaterole AND NOT rolcreatedb
                      AND NOT rolreplication AND NOT rolbypassrls)
       OR pg_catalog.has_database_privilege('atlas_settlement_worker', 'warehouse', 'CONNECT')
       OR pg_catalog.has_table_privilege('atlas_settlement_worker','account_sessions','SELECT')
       OR pg_catalog.has_table_privilege('atlas_settlement_worker','export_parts','SELECT')
       OR pg_catalog.has_table_privilege('atlas_settlement_worker','finance_closings','INSERT')
       OR pg_catalog.has_table_privilege('atlas_settlement_worker','finance_delivery_parts','INSERT')
       OR pg_catalog.has_table_privilege('atlas_settlement_worker','audit_traces','UPDATE')
    THEN
        RAISE EXCEPTION 'Check the settlement worker role and database isolation first';
    END IF;
    EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO atlas_settlement_worker', current_schema());
END
$verify$;

GRANT SELECT ON domains, data_assets, asset_bindings, semantic_metrics,
    rbac_policies, access_cases, asset_quality_snapshots, monthly_reports,
    report_editions, account_authorities, finance_delivery_parts TO atlas_settlement_worker;

-- Locking the exact report, identity and domain requires a column privilege.
GRANT UPDATE (updated_at) ON domains TO atlas_settlement_worker;
GRANT UPDATE (version) ON monthly_reports, account_authorities TO atlas_settlement_worker;

GRANT SELECT, UPDATE ON finance_books, finance_deliveries, finance_adjustments TO atlas_settlement_worker;
GRANT SELECT, INSERT, UPDATE ON finance_positions TO atlas_settlement_worker;
GRANT INSERT ON finance_postings, finance_posted_parts, finance_operators, audit_traces TO atlas_settlement_worker;
