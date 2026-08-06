"""Unity Catalog governance model: namespaces, grants, tags, lineage.

The governance/access/lineage layer the role requires, expressed as a declarative
model that maps to Unity Catalog objects (catalog -> schema -> table, GRANTs,
column tags, and system.access lineage).
"""
from __future__ import annotations

UNITY_CATALOG = {
    "catalog": "grants_platform",
    "schemas": {
        "bronze": {"comment": "raw CDC change records", "access": ["data_engineers"]},
        "silver": {"comment": "cleaned, MERGE-upserted current + SCD2 history",
                   "access": ["data_engineers", "analysts"]},
        "gold": {"comment": "curated award marts for BI", "access": ["analysts", "bi_consumers"]},
    },
    "grants": [
        "GRANT USE CATALOG ON grants_platform TO data_engineers",
        "GRANT ALL PRIVILEGES ON SCHEMA grants_platform.bronze TO data_engineers",
        "GRANT SELECT ON SCHEMA grants_platform.silver TO analysts",
        "GRANT SELECT ON SCHEMA grants_platform.gold TO bi_consumers",
    ],
    "column_tags": {
        "silver.awards_current.recipient_id": ["pii", "confidential"],
        "silver.awards_current.amount": ["financial"],
    },
    "lineage": [
        "data/landing/*.json -> bronze.awards_cdc (Auto Loader)",
        "bronze.awards_cdc -> silver.awards_current (MERGE upsert, SCD1)",
        "bronze.awards_cdc -> silver.awards_history (SCD2)",
        "silver.awards_current -> gold.* (aggregations)",
    ],
}


def summary(con) -> dict:
    """Runtime governance snapshot from the local warehouse."""
    dq_fail = con.execute("SELECT COUNT(*) FROM ops.dq_results WHERE NOT passed").fetchone()[0]
    checkpoints = con.execute("SELECT COUNT(*) FROM ops.checkpoint").fetchone()[0]
    return {
        "catalog": UNITY_CATALOG["catalog"],
        "schemas": list(UNITY_CATALOG["schemas"]),
        "pii_tagged_columns": [c for c, tags in UNITY_CATALOG["column_tags"].items() if "pii" in tags],
        "lineage_edges": len(UNITY_CATALOG["lineage"]),
        "batches_checkpointed": checkpoints,
        "dq_expectations_failed": dq_fail,
    }
