"""Local Delta-lakehouse mirror (DuckDB) of the Databricks/PySpark pipeline.

Executes the SAME medallion + CDC-merge logic that pyspark/ implements against
Delta Lake, so the engineering behavior is runnable and testable without a Spark
cluster:

  - incremental ingestion with a checkpoint (idempotent; re-running a batch is a no-op)
  - bronze: append-only raw change records + ingest metadata
  - silver: Delta-MERGE-style upsert to current state (SCD Type 1) using DuckDB
    INSERT ... ON CONFLICT DO UPDATE, deletes applied, plus an SCD Type 2 history
    table that closes out old versions and opens new ones
  - data-quality expectations gate (Delta Live Tables `expect` pattern)
  - gold: curated award marts

The DuckDB `ON CONFLICT DO UPDATE` is the local analogue of Delta `MERGE INTO`.
"""
from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pandas as pd

_COLS = ["award_id", "agency", "program", "status", "amount", "recipient_id", "op", "cdc_ts"]

DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.checkpoint (batch_file TEXT PRIMARY KEY, processed_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ops.dq_results (
    batch_file TEXT, expectation TEXT, severity TEXT, violations INT, passed BOOLEAN);

CREATE TABLE IF NOT EXISTS bronze.awards_cdc (
    award_id TEXT, agency TEXT, program TEXT, status TEXT, amount DOUBLE,
    recipient_id TEXT, op TEXT, cdc_ts TEXT, _batch_file TEXT, _ingested_at TIMESTAMP);

-- Silver current-state (SCD1): one row per award, latest version
CREATE TABLE IF NOT EXISTS silver.awards_current (
    award_id TEXT PRIMARY KEY, agency TEXT, program TEXT, status TEXT,
    amount DOUBLE, recipient_id TEXT, cdc_ts TEXT, _updated_at TIMESTAMP);

-- Silver history (SCD2): full change history with validity windows
CREATE TABLE IF NOT EXISTS silver.awards_history (
    award_id TEXT, agency TEXT, program TEXT, status TEXT, amount DOUBLE,
    recipient_id TEXT, valid_from TEXT, valid_to TEXT, is_current BOOLEAN);
"""

# Data-quality expectations (Delta Live Tables style: name, predicate, severity)
EXPECTATIONS = [
    ("amount_positive", "amount > 0", "fail"),
    ("status_in_domain", "status IN ('Posted','Awarded','Active','Closed')", "fail"),
    ("award_id_not_null", "award_id IS NOT NULL", "fail"),
]


def connect(db: str = "data/lakehouse.duckdb"):
    Path(db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(db)
    con.execute(DDL)
    return con


def _already_processed(con, batch_file: str) -> bool:
    return con.execute("SELECT COUNT(*) FROM ops.checkpoint WHERE batch_file = ?",
                       [batch_file]).fetchone()[0] > 0


def run_expectations(con, records: list[dict], batch_file: str) -> dict:
    """Validate a micro-batch; quarantine failing rows; log results."""
    df = pd.DataFrame(records, columns=_COLS)
    df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
    con.register("_batch_df", df)
    con.execute("CREATE OR REPLACE TEMP TABLE _batch AS SELECT * FROM _batch_df")
    con.unregister("_batch_df")
    total = con.execute("SELECT COUNT(*) FROM _batch").fetchone()[0]
    critical_fail = 0
    for name, pred, sev in EXPECTATIONS:
        v = con.execute(f"SELECT COUNT(*) FROM _batch WHERE NOT ({pred})").fetchone()[0]
        # deletes carry the prior (valid) values; exempt op='D' from amount/status checks
        if name in ("amount_positive", "status_in_domain"):
            v = con.execute(f"SELECT COUNT(*) FROM _batch WHERE op <> 'D' AND NOT ({pred})").fetchone()[0]
        passed = v == 0
        if not passed and sev == "fail":
            critical_fail += 1
        con.execute("INSERT INTO ops.dq_results VALUES (?,?,?,?,?)",
                    [batch_file, name, sev, int(v), passed])
    # quarantine: keep only rows passing all fail-severity checks (deletes always kept)
    con.execute("CREATE OR REPLACE TEMP TABLE _clean AS SELECT * FROM _batch WHERE "
                "op = 'D' OR (amount > 0 AND status IN ('Posted','Awarded','Active','Closed') "
                "AND award_id IS NOT NULL)")
    clean = con.execute("SELECT COUNT(*) FROM _clean").fetchone()[0]
    return {"rows": total, "clean": clean, "quarantined": total - clean,
            "critical_fail": critical_fail}


def process_batch(con, batch_file: str) -> dict:
    """Incrementally ingest one micro-batch: idempotent, DQ-gated, MERGE-upsert."""
    if _already_processed(con, batch_file):
        return {"batch_file": batch_file, "skipped": True, "reason": "already processed"}

    records = json.loads(Path(batch_file).read_text())
    dq = run_expectations(con, records, batch_file)

    # BRONZE: append ALL raw clean change records with ingest metadata
    con.execute(f"INSERT INTO bronze.awards_cdc SELECT *, '{batch_file}', now() FROM _clean")

    # Deduplicate to the LATEST change per award_id (a key may change more than
    # once within a batch) — the local analogue of the PySpark row_number filter.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _latest AS
        SELECT * EXCLUDE(_rn) FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY award_id ORDER BY cdc_ts DESC) AS _rn
            FROM _clean) WHERE _rn = 1
    """)

    # SILVER SCD2: close out the open version for any key that is about to change...
    con.execute("""
        UPDATE silver.awards_history h SET valid_to = c.cdc_ts, is_current = FALSE
        FROM _latest c WHERE h.award_id = c.award_id AND h.is_current
    """)
    # ...then open a new current version for inserts/updates
    con.execute("""
        INSERT INTO silver.awards_history
        SELECT award_id, agency, program, status, amount, recipient_id,
               cdc_ts AS valid_from, NULL AS valid_to, TRUE AS is_current
        FROM _latest WHERE op IN ('I','U')
    """)

    # SILVER SCD1 current: MERGE upsert (ON CONFLICT) for I/U, delete for D
    con.execute("""
        INSERT INTO silver.awards_current
        SELECT award_id, agency, program, status, amount, recipient_id, cdc_ts, now()
        FROM _latest WHERE op IN ('I','U')
        ON CONFLICT (award_id) DO UPDATE SET
            agency = excluded.agency, program = excluded.program, status = excluded.status,
            amount = excluded.amount, recipient_id = excluded.recipient_id,
            cdc_ts = excluded.cdc_ts, _updated_at = now()
    """)
    con.execute("DELETE FROM silver.awards_current WHERE award_id IN "
                "(SELECT award_id FROM _latest WHERE op = 'D')")

    con.execute("INSERT INTO ops.checkpoint VALUES (?, now())", [batch_file])
    con.commit()
    return {"batch_file": batch_file, "skipped": False, **dq,
            "current_rows": con.execute("SELECT COUNT(*) FROM silver.awards_current").fetchone()[0]}


def build_gold(con) -> None:
    con.execute("""
        CREATE OR REPLACE TABLE gold.award_spend_by_agency AS
        SELECT agency, COUNT(*) AS awards, ROUND(SUM(amount),2) AS total_amount,
               ROUND(AVG(amount),2) AS avg_amount
        FROM silver.awards_current GROUP BY agency ORDER BY total_amount DESC
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.award_status_funnel AS
        SELECT status, COUNT(*) AS awards, ROUND(SUM(amount),2) AS total_amount
        FROM silver.awards_current GROUP BY status
    """)
    con.execute("""
        CREATE OR REPLACE TABLE gold.program_summary AS
        SELECT program, COUNT(*) AS awards, ROUND(SUM(amount),2) AS total_amount
        FROM silver.awards_current GROUP BY program ORDER BY total_amount DESC
    """)
