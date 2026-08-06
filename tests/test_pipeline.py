"""Tests for the local Delta-mirror engine: CDC merge, SCD2, idempotency, DQ, DAG."""
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


@pytest.fixture(scope="module")
def report(tmp_path_factory):
    os.chdir(tmp_path_factory.mktemp("ddp"))
    import run_pipeline
    return run_pipeline.main()


# ---------- CDC merge / SCD1 ----------
def test_current_state_has_no_duplicates(report):
    import duckdb
    con = duckdb.connect("data/lakehouse.duckdb")
    dupes = con.execute("""SELECT COUNT(*) FROM (
        SELECT award_id FROM silver.awards_current GROUP BY award_id HAVING COUNT(*)>1)""").fetchone()[0]
    assert dupes == 0                       # MERGE upsert keeps one row per key
    con.close()


def test_deletes_removed_from_current(report):
    import duckdb
    con = duckdb.connect("data/lakehouse.duckdb")
    # any award whose latest bronze op was 'D' must be absent from current
    deleted = con.execute("""
        WITH latest AS (
          SELECT award_id, op, ROW_NUMBER() OVER (PARTITION BY award_id ORDER BY cdc_ts DESC) rn
          FROM bronze.awards_cdc)
        SELECT COUNT(*) FROM latest l JOIN silver.awards_current c USING (award_id)
        WHERE l.rn = 1 AND l.op = 'D'""").fetchone()[0]
    assert deleted == 0
    con.close()


# ---------- SCD2 history ----------
def test_scd2_tracks_multiple_versions(report):
    assert report["awards_with_multiple_versions"] > 0
    assert report["scd2_history_rows"] >= report["silver_current_awards"]


def test_scd2_one_current_version_per_award(report):
    import duckdb
    con = duckdb.connect("data/lakehouse.duckdb")
    bad = con.execute("""SELECT COUNT(*) FROM (
        SELECT award_id FROM silver.awards_history WHERE is_current
        GROUP BY award_id HAVING COUNT(*) > 1)""").fetchone()[0]
    assert bad == 0                         # exactly one open version per award
    con.close()


# ---------- idempotency ----------
def test_reprocessing_batch_is_noop(report):
    assert report["idempotent_reprocess_skipped"] is True


# ---------- data quality ----------
def test_dq_expectations_ran_and_flagged(report):
    assert report["dq_expectations_failed"] > 0    # injected bad rows were caught
    import duckdb
    con = duckdb.connect("data/lakehouse.duckdb")
    # no negative amounts survive to silver current
    assert con.execute("SELECT COUNT(*) FROM silver.awards_current WHERE amount <= 0").fetchone()[0] == 0
    con.close()


# ---------- orchestration ----------
def test_dag_succeeded(report):
    assert report["dag_all_succeeded"] is True


def test_orchestrator_topological_order_and_retry():
    from orchestrator import DagRunner, Task
    calls = []
    tasks = [
        Task("a", lambda c: calls.append("a") or {}),
        Task("b", lambda c: calls.append("b") or {}, depends_on=["a"]),
        Task("c", lambda c: calls.append("c") or {}, depends_on=["b"]),
    ]
    DagRunner(tasks).run({})
    assert calls == ["a", "b", "c"]          # dependency order respected


def test_orchestrator_skips_downstream_on_failure():
    from orchestrator import DagRunner, Task
    def boom(c): raise RuntimeError("fail")
    tasks = [Task("a", boom, max_retries=1),
             Task("b", lambda c: {}, depends_on=["a"])]
    out = DagRunner(tasks).run({})
    log = {r["task"]: r["status"] for r in out["_run_log"]}
    assert log["a"] == "FAILED" and log["b"] == "SKIPPED"


# ---------- governance ----------
def test_governance_reports_pii_and_lineage(report):
    g = report["governance"]
    assert g["pii_tagged_columns"]
    assert g["lineage_edges"] >= 3
