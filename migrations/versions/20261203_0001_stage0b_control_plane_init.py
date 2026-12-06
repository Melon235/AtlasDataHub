"""Stage 0B initial schema for Control Plane 7 core governance & audit tables."""

from alembic import op

revision = "20261203_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")

    # 1. domains
    op.execute(
        """
        CREATE TABLE domains (
            domain_id TEXT NOT NULL,
            display_name TEXT NOT NULL,
            owner TEXT NOT NULL,
            default_classification TEXT NOT NULL DEFAULT 'INTERNAL',
            domain_epoch BIGINT NOT NULL DEFAULT 1,
            knowledge_dir_relpath TEXT NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT true,
            metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_domains PRIMARY KEY (domain_id),
            CONSTRAINT ck_domains_slug_format CHECK (
                domain_id ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
            ),
            CONSTRAINT ck_domains_default_classification CHECK (
                default_classification IN (
                    'PUBLIC_INTERNAL', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'
                )
            ),
            CONSTRAINT ck_domains_epoch_positive CHECK (domain_epoch >= 1),
            CONSTRAINT ck_domains_metadata_object CHECK (jsonb_typeof(metadata) = 'object')
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_domains_display_name_trgm
        ON domains USING gin (display_name gin_trgm_ops)
        """
    )

    # 2. data_assets
    op.execute(
        """
        CREATE TABLE data_assets (
            asset_id TEXT NOT NULL,
            domain_id TEXT NOT NULL,
            asset_name TEXT NOT NULL,
            asset_type TEXT NOT NULL,
            classification TEXT NOT NULL DEFAULT 'INTERNAL',
            schema_columns JSONB NOT NULL DEFAULT '[]'::jsonb,
            description TEXT NOT NULL DEFAULT '',
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_data_assets PRIMARY KEY (asset_id),
            CONSTRAINT fk_data_assets_domain FOREIGN KEY (domain_id)
                REFERENCES domains (domain_id),
            CONSTRAINT uq_data_assets_domain_name UNIQUE (domain_id, asset_name),
            CONSTRAINT ck_data_assets_type CHECK (
                asset_type IN ('WAREHOUSE_TABLE', 'DERIVED_TABLE', 'KNOWLEDGE_DOC', 'METRIC_VIEW')
            ),
            CONSTRAINT ck_data_assets_classification CHECK (
                classification IN (
                    'PUBLIC_INTERNAL', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'
                )
            ),
            CONSTRAINT ck_data_assets_schema_columns_array CHECK (
                jsonb_typeof(schema_columns) = 'array'
            )
        )
        """
    )
    op.execute("CREATE INDEX ix_data_assets_domain_id ON data_assets (domain_id)")
    op.execute(
        """
        CREATE INDEX ix_data_assets_search_trgm
        ON data_assets USING gin ((asset_name || ' ' || description) gin_trgm_ops)
        """
    )

    # 3. asset_bindings
    op.execute(
        """
        CREATE TABLE asset_bindings (
            binding_id TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            domain_id TEXT NOT NULL,
            raw_source_ref TEXT,
            derived_warehouse_table TEXT,
            knowledge_document_id TEXT,
            knowledge_revision_id TEXT,
            masking_pushed_down BOOLEAN NOT NULL DEFAULT true,
            binding_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_asset_bindings PRIMARY KEY (binding_id),
            CONSTRAINT fk_asset_bindings_asset FOREIGN KEY (asset_id)
                REFERENCES data_assets (asset_id),
            CONSTRAINT fk_asset_bindings_domain FOREIGN KEY (domain_id)
                REFERENCES domains (domain_id),
            CONSTRAINT ck_asset_bindings_target_present CHECK (
                derived_warehouse_table IS NOT NULL OR knowledge_document_id IS NOT NULL
            ),
            CONSTRAINT ck_asset_bindings_metadata_object CHECK (
                jsonb_typeof(binding_metadata) = 'object'
            )
        )
        """
    )
    op.execute("CREATE INDEX ix_asset_bindings_asset_id ON asset_bindings (asset_id)")
    op.execute(
        "CREATE INDEX ix_asset_bindings_derived_table ON asset_bindings (derived_warehouse_table)"
    )

    # 4. semantic_metrics
    op.execute(
        """
        CREATE TABLE semantic_metrics (
            metric_id TEXT NOT NULL,
            domain_id TEXT NOT NULL,
            metric_code TEXT NOT NULL,
            display_name TEXT NOT NULL,
            sql_expression TEXT NOT NULL,
            target_derived_table TEXT NOT NULL,
            unit TEXT,
            classification TEXT NOT NULL DEFAULT 'INTERNAL',
            governing_document_id TEXT NOT NULL,
            governing_doc_version TEXT NOT NULL,
            governing_doc_revision_id TEXT NOT NULL,
            governing_doc_content_hash TEXT NOT NULL,
            citation_anchor_id TEXT,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_semantic_metrics PRIMARY KEY (metric_id),
            CONSTRAINT fk_semantic_metrics_domain FOREIGN KEY (domain_id)
                REFERENCES domains (domain_id),
            CONSTRAINT uq_semantic_metrics_domain_code UNIQUE (domain_id, metric_code),
            CONSTRAINT ck_semantic_metrics_classification CHECK (
                classification IN (
                    'PUBLIC_INTERNAL', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'
                )
            ),
            CONSTRAINT ck_semantic_metrics_local_citation CHECK (
                citation_anchor_id IS NULL OR citation_anchor_id ~ '^L[1-9][0-9]*$'
            )
        )
        """
    )
    op.execute("CREATE INDEX ix_semantic_metrics_domain_id ON semantic_metrics (domain_id)")
    op.execute(
        """
        CREATE INDEX ix_semantic_metrics_display_name_trgm
        ON semantic_metrics USING gin (display_name gin_trgm_ops)
        """
    )

    # 5. rbac_policies
    op.execute(
        """
        CREATE TABLE rbac_policies (
            policy_id TEXT NOT NULL,
            principal_match TEXT NOT NULL,
            domain_id TEXT NOT NULL,
            max_clearance TEXT NOT NULL,
            allowed_assets JSONB NOT NULL DEFAULT '[]'::jsonb,
            denied_columns JSONB NOT NULL DEFAULT '[]'::jsonb,
            row_filter_sql TEXT,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_rbac_policies PRIMARY KEY (policy_id),
            CONSTRAINT fk_rbac_policies_domain FOREIGN KEY (domain_id)
                REFERENCES domains (domain_id),
            CONSTRAINT ck_rbac_policies_max_clearance CHECK (
                max_clearance IN (
                    'PUBLIC_INTERNAL', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'
                )
            ),
            CONSTRAINT ck_rbac_policies_allowed_assets_array CHECK (
                jsonb_typeof(allowed_assets) = 'array'
            ),
            CONSTRAINT ck_rbac_policies_denied_columns_array CHECK (
                jsonb_typeof(denied_columns) = 'array'
            )
        )
        """
    )
    op.execute(
        "CREATE INDEX ix_rbac_policies_principal_domain ON rbac_policies (principal_match, domain_id)"
    )

    # 6. asset_quality_snapshots
    op.execute(
        """
        CREATE TABLE asset_quality_snapshots (
            snapshot_id TEXT NOT NULL,
            asset_id TEXT NOT NULL,
            domain_id TEXT NOT NULL,
            quality_status TEXT NOT NULL,
            row_count BIGINT NOT NULL,
            null_rate DOUBLE PRECISION NOT NULL,
            freshness_lag_seconds BIGINT NOT NULL,
            masking_verified BOOLEAN NOT NULL,
            metrics_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            checked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_asset_quality_snapshots PRIMARY KEY (snapshot_id),
            CONSTRAINT fk_quality_snapshots_asset FOREIGN KEY (asset_id)
                REFERENCES data_assets (asset_id),
            CONSTRAINT fk_quality_snapshots_domain FOREIGN KEY (domain_id)
                REFERENCES domains (domain_id),
            CONSTRAINT ck_quality_snapshots_status CHECK (
                quality_status IN ('PASS', 'WARN', 'FAIL', 'UNKNOWN')
            ),
            CONSTRAINT ck_quality_snapshots_row_count_nonneg CHECK (row_count >= 0),
            CONSTRAINT ck_quality_snapshots_null_rate_bounds CHECK (
                null_rate >= 0.0 AND null_rate <= 1.0
            ),
            CONSTRAINT ck_quality_snapshots_lag_nonneg CHECK (freshness_lag_seconds >= 0),
            CONSTRAINT ck_quality_snapshots_payload_object CHECK (
                jsonb_typeof(metrics_payload) = 'object'
            )
        )
        """
    )
    op.execute(
        "CREATE INDEX ix_quality_snapshots_asset_checked ON asset_quality_snapshots (asset_id, checked_at DESC)"
    )

    # 7. audit_traces
    op.execute(
        """
        CREATE TABLE audit_traces (
            trace_id TEXT NOT NULL,
            principal_id TEXT NOT NULL,
            mcp_session_id TEXT NOT NULL,
            action TEXT NOT NULL,
            requested_domains JSONB NOT NULL DEFAULT '[]'::jsonb,
            effective_domains JSONB NOT NULL DEFAULT '[]'::jsonb,
            sql_decision_outcome TEXT,
            retry_class TEXT NOT NULL DEFAULT 'NONE',
            rag_revision_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
            local_citation_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
            web_invoked BOOLEAN NOT NULL DEFAULT false,
            conflict_severity TEXT NOT NULL DEFAULT 'NONE',
            status_code TEXT NOT NULL,
            audit_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT pk_audit_traces PRIMARY KEY (trace_id),
            CONSTRAINT ck_audit_traces_mcp_session_format CHECK (
                mcp_session_id ~ '^mcp_[A-Za-z0-9_-]{8,96}$'
            ),
            CONSTRAINT ck_audit_traces_sql_outcome CHECK (
                sql_decision_outcome IS NULL OR sql_decision_outcome IN (
                    'ALLOW', 'REPAIRABLE_REJECT', 'TERMINAL_BLOCK'
                )
            ),
            CONSTRAINT ck_audit_traces_retry_class CHECK (
                retry_class IN (
                    'NONE', 'SYNTAX_REPAIRABLE', 'SCHEMA_MISMATCH_REPAIRABLE', 'TERMINAL_BLOCK'
                )
            ),
            CONSTRAINT ck_audit_traces_adr003_no_web CHECK (web_invoked = false),
            CONSTRAINT ck_audit_traces_conflict_severity CHECK (
                conflict_severity IN ('NONE', 'LOW', 'MEDIUM', 'HIGH', 'CRITICAL')
            ),
            CONSTRAINT ck_audit_traces_requested_domains_array CHECK (
                jsonb_typeof(requested_domains) = 'array'
            ),
            CONSTRAINT ck_audit_traces_effective_domains_array CHECK (
                jsonb_typeof(effective_domains) = 'array'
            ),
            CONSTRAINT ck_audit_traces_rag_revisions_array CHECK (
                jsonb_typeof(rag_revision_ids) = 'array'
            ),
            CONSTRAINT ck_audit_traces_local_citations_array CHECK (
                jsonb_typeof(local_citation_ids) = 'array'
            ),
            CONSTRAINT ck_audit_traces_payload_object CHECK (
                jsonb_typeof(audit_payload) = 'object'
            )
        )
        """
    )
    op.execute(
        "CREATE INDEX ix_audit_traces_principal_created ON audit_traces (principal_id, created_at DESC)"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS audit_traces")
    op.execute("DROP TABLE IF EXISTS asset_quality_snapshots")
    op.execute("DROP TABLE IF EXISTS rbac_policies")
    op.execute("DROP TABLE IF EXISTS semantic_metrics")
    op.execute("DROP TABLE IF EXISTS asset_bindings")
    op.execute("DROP TABLE IF EXISTS data_assets")
    op.execute("DROP TABLE IF EXISTS domains")
