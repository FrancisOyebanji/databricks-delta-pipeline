# Databricks Delta Pipeline — Incremental CDC, MERGE/SCD2, Orchestration & Governance

**A Databricks/Delta-Lake data-engineering pipeline for a federal grants CDC feed: incremental micro-batch ingestion, Delta MERGE upserts (SCD Type 1 current + SCD Type 2 history), a Delta Live Tables-style data-quality gate, an orchestration DAG with retries, Unity Catalog governance, and full CI/CD (Databricks Asset Bundle + GitHub Actions + Terraform). Production PySpark/Delta code plus a runnable local mirror.**

> **In one breath:** Built a production-shaped Databricks data-engineering pipeline that ingests change-data-capture micro-batches into a Delta medallion lakehouse — idempotent incremental ingestion, Delta `MERGE INTO` upserts maintaining an SCD Type 1 current-state table and an SCD Type 2 history table, a Delta Live Tables-style data-quality expectations gate, an orchestration DAG with per-task retries and dependency-aware skipping, Unity Catalog governance (schemas, least-privilege grants, PII column tags, lineage), and CI/CD via Databricks Asset Bundles, GitHub Actions, and Terraform — with the PySpark/Delta code as the deployment target and a DuckDB mirror so the CDC-merge logic is runnable and unit-tested offline.

## Two layers: production target + runnable mirror

| | Production (Databricks) | Runnable mirror (offline) |
|---|---|---|
| Ingestion | [`pyspark/bronze_ingest.py`](pyspark/bronze_ingest.py) — Auto Loader structured streaming | [`src/lakehouse.py`](src/lakehouse.py) — idempotent micro-batch loader |
| CDC merge | [`pyspark/silver_merge.py`](pyspark/silver_merge.py) — Delta `MERGE INTO` + SCD2 | DuckDB `ON CONFLICT DO UPDATE` (same semantics) |
| SQL | [`sql/delta_merge.sql`](sql/delta_merge.sql) — Databricks MERGE | runs on DuckDB |
| Orchestration | Databricks Workflow ([`databricks.yml`](databricks.yml)) | [`src/orchestrator.py`](src/orchestrator.py) — DAG runner |

The Delta/PySpark code is the deployment artifact (syntax-checked in CI); the DuckDB mirror runs the identical CDC-merge/SCD2/DQ logic so it's verifiable without a Spark cluster.

## Run the mirror

```bash
pip install -r requirements.txt
python src/run_pipeline.py     # generate CDC batches -> orchestrated incremental ingest -> gold
python -m pytest tests/ -q     # 10 tests: CDC merge, SCD2, idempotency, DQ, DAG, governance
```

Verified run: 4 CDC micro-batches through the orchestration DAG (all SUCCESS), **1,743 current awards** after merges/deletes, **2,490 SCD2 history rows** (617 awards with >1 version tracked), re-running a batch is a **no-op (idempotent)**, and the DQ gate flags injected bad rows.

## The engineering mechanics (what this repo is really about)

- **Incremental ingestion, idempotent.** Each micro-batch is checkpointed; re-processing a batch is a no-op — the exactly-once guarantee Auto Loader gives, reproduced with a checkpoint table. Deduplication to the latest change per key handles multiple changes to one record within a batch.
- **Delta MERGE / CDC upsert.** Inserts/updates upsert the current-state table; deletes remove; the SCD Type 2 history table closes the old version (`valid_to`, `is_current=false`) and opens a new one — a test proves exactly one open version per key.
- **Data-quality expectations.** A DLT-style `expect_or_drop` gate quarantines rows failing critical checks (negative amounts, bad status) before they reach silver, logging results to `ops.dq_results`.
- **Orchestration DAG.** Tasks declare dependencies; the runner topologically orders them, retries on failure, and skips downstream tasks when an upstream one fails — the Databricks Workflow pattern.
- **Governance.** Unity Catalog namespaces with least-privilege grants, PII column tags, and lineage ([`src/governance.py`](src/governance.py), [`infra/unity_catalog.tf`](infra/unity_catalog.tf)).
- **CI/CD.** [`.github/workflows/ci.yml`](.github/workflows/ci.yml) tests the mirror + syntax-checks the PySpark, validates the Asset Bundle, and deploys on `main`; [`databricks.yml`](databricks.yml) is the DAB; [`infra/`](infra/) provisions the catalog with Terraform.

## Structure

```
pyspark/                 Databricks/Delta production code (Auto Loader stream, MERGE, SCD2)
src/generate_cdc.py      synthetic grants CDC micro-batches (I/U/D + DQ defects)
src/lakehouse.py         local Delta mirror: idempotent ingest, MERGE upsert, SCD2, DQ gate, gold
src/orchestrator.py      DAG runner (topo order, retries, dependency-aware skip)
src/governance.py        Unity Catalog model (schemas, grants, PII tags, lineage)
src/run_pipeline.py      end-to-end orchestrated run
sql/delta_merge.sql      Databricks MERGE (SCD1 + SCD2)   sql/gold_marts.sql  curated marts
databricks.yml           Databricks Asset Bundle (jobs, clusters, schedule)
.github/workflows/ci.yml CI/CD: test -> validate bundle -> deploy
infra/unity_catalog.tf   Terraform: catalog, schemas, grants
tests/test_pipeline.py   10 tests across merge/SCD2/idempotency/DQ/DAG/governance
```

## Data & compliance

All grants/awards CDC data is synthetic and seeded. No real award, recipient, or agency data is used or represented.

---

*Francis Oluwatobi · oluwatobi.ou@gmail.com*
