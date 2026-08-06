"""Run the end-to-end incremental Delta pipeline as an orchestrated DAG."""
from __future__ import annotations

import json
from pathlib import Path

import generate_cdc
import governance
import lakehouse
from orchestrator import DagRunner, Task

DB = "data/lakehouse.duckdb"


def main() -> dict:
    Path("data").mkdir(exist_ok=True)
    if Path(DB).exists():
        Path(DB).unlink()

    print("=== Generating CDC micro-batches ===")
    batch_files = generate_cdc.generate()
    con = lakehouse.connect(DB)

    # Orchestration DAG: ingest each batch (sequential deps) -> gold -> govern
    def make_ingest(bf):
        def _t(ctx):
            res = lakehouse.process_batch(con, bf)
            ctx.setdefault("batch_results", []).append(res)
            return ctx
        return _t

    tasks = []
    prev = None
    for i, bf in enumerate(batch_files):
        name = f"ingest_batch_{i}"
        tasks.append(Task(name, make_ingest(bf), depends_on=[prev] if prev else []))
        prev = name
    tasks.append(Task("build_gold", lambda ctx: (lakehouse.build_gold(con), ctx)[1], depends_on=[prev]))
    tasks.append(Task("governance", lambda ctx: {**ctx, "governance": governance.summary(con)},
                      depends_on=["build_gold"]))

    print("=== Running orchestration DAG ===")
    ctx = DagRunner(tasks).run({})
    for r in ctx["_run_log"]:
        print(f"   {r['task']:<18} {r['status']} (attempt {r.get('attempts','-')})")

    # Idempotency demonstration: re-process batch 0 -> should be a no-op
    reprocess = lakehouse.process_batch(con, batch_files[0])
    print(f"=== Idempotency: re-run batch 0 -> skipped={reprocess.get('skipped')} ===")

    # Metrics
    current = con.execute("SELECT COUNT(*) FROM silver.awards_current").fetchone()[0]
    history = con.execute("SELECT COUNT(*) FROM silver.awards_history").fetchone()[0]
    dq = con.execute("SELECT COUNT(*) FROM ops.dq_results WHERE NOT passed").fetchone()[0]
    agency = con.execute("SELECT * FROM gold.award_spend_by_agency").fetchdf().to_dict("records")
    scd2_multi = con.execute("""SELECT COUNT(*) FROM (
        SELECT award_id FROM silver.awards_history GROUP BY award_id HAVING COUNT(*) > 1)""").fetchone()[0]

    print(f"=== Silver current: {current:,} awards | SCD2 history rows: {history:,} "
          f"({scd2_multi:,} awards with >1 version) ===")

    report = {
        "batches_processed": len(batch_files),
        "silver_current_awards": current,
        "scd2_history_rows": history,
        "awards_with_multiple_versions": scd2_multi,
        "dq_expectations_failed": dq,
        "idempotent_reprocess_skipped": bool(reprocess.get("skipped")),
        "dag_all_succeeded": ctx["_all_succeeded"],
        "gold_spend_by_agency": agency,
        "governance": ctx["governance"],
    }
    con.close()
    Path("reports").mkdir(exist_ok=True)
    Path("reports/pipeline_report.json").write_text(json.dumps(report, indent=2, default=str))
    print(f"\nReport written to reports/pipeline_report.json")
    return report


if __name__ == "__main__":
    main()
