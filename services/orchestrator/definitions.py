from dagster import AssetSelection, Definitions, define_asset_job, in_process_executor

from services.orchestrator.assets import DOMAINS, knowledge_policy_documents_synced
from services.orchestrator.resources import governed_runtime

groups = ["sales_domain", "finance_domain", "hr_domain"]
defs = Definitions(
    assets=[a for assets, _ in DOMAINS for a in assets] + [knowledge_policy_documents_synced],
    asset_checks=[check for _, check in DOMAINS],
    resources={"governance": governed_runtime},
    executor=in_process_executor,
    jobs=[
        *(
            define_asset_job(
                g.removesuffix("_domain") + "_governed_publish_job",
                selection=AssetSelection.groups(g),
                description="执行域内受控发布。",
            )
            for g in groups
        ),
        define_asset_job(
            "all_domains_governed_publish_job",
            selection=AssetSelection.groups(*groups),
            description="执行三域写时脱敏与受控发布。",
        ),
        define_asset_job(
            "knowledge_governance_sync_job",
            selection=AssetSelection.groups("knowledge_governance"),
            description="同步本地治理知识。",
        ),
    ],
)
