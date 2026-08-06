"""Silver CDC MERGE — Delta Lake upsert (SCD1 current) + SCD2 history.

Production Databricks/PySpark code implementing the change-data-capture merge the
local mirror (src/lakehouse.py) reproduces on DuckDB. Uses Delta `MERGE INTO` for
the current-state upsert and a two-step close-out/insert for SCD Type 2 history.
Data-quality expectations mirror Delta Live Tables `expect_or_drop`.
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

VALID_STATUS = ("Posted", "Awarded", "Active", "Closed")


def latest_change_per_key(spark, bronze_table, since_version=None):
    """Deduplicate to the latest change per award_id in the new bronze data."""
    df = spark.read.table(bronze_table)
    w = F.expr("row_number() OVER (PARTITION BY award_id ORDER BY cdc_ts DESC)")
    return df.withColumn("_rn", w).filter("_rn = 1").drop("_rn")


def apply_expectations(df):
    """DLT-style expect_or_drop: quarantine rows failing critical checks (deletes exempt)."""
    return df.filter(
        (F.col("op") == "D") |
        ((F.col("amount") > 0) & F.col("status").isin(*VALID_STATUS) & F.col("award_id").isNotNull()))


def merge_silver_current(spark: SparkSession, changes, current_table: str):
    """Delta MERGE upsert into the current-state table; delete on op='D'."""
    tgt = DeltaTable.forName(spark, current_table)
    (tgt.alias("t")
        .merge(changes.alias("s"), "t.award_id = s.award_id")
        .whenMatchedDelete(condition="s.op = 'D'")
        .whenMatchedUpdate(condition="s.op = 'U'", set={
            "agency": "s.agency", "program": "s.program", "status": "s.status",
            "amount": "s.amount", "recipient_id": "s.recipient_id",
            "cdc_ts": "s.cdc_ts", "_updated_at": F.current_timestamp()})
        .whenNotMatchedInsert(condition="s.op <> 'D'", values={
            "award_id": "s.award_id", "agency": "s.agency", "program": "s.program",
            "status": "s.status", "amount": "s.amount", "recipient_id": "s.recipient_id",
            "cdc_ts": "s.cdc_ts", "_updated_at": F.current_timestamp()})
        .execute())


def append_scd2_history(spark: SparkSession, changes, history_table: str):
    """Close out current versions being changed, then insert the new versions."""
    hist = DeltaTable.forName(spark, history_table)
    (hist.alias("h")
        .merge(changes.alias("s"), "h.award_id = s.award_id AND h.is_current = true")
        .whenMatchedUpdate(set={"valid_to": "s.cdc_ts", "is_current": F.lit(False)})
        .execute())
    new_versions = (changes.filter("op IN ('I','U')")
        .select("award_id", "agency", "program", "status", "amount", "recipient_id",
                F.col("cdc_ts").alias("valid_from"),
                F.lit(None).cast("string").alias("valid_to"),
                F.lit(True).alias("is_current")))
    new_versions.write.format("delta").mode("append").saveAsTable(history_table)


def run(spark: SparkSession):
    changes = apply_expectations(latest_change_per_key(spark, "grants_platform.bronze.awards_cdc"))
    changes.cache()
    append_scd2_history(spark, changes, "grants_platform.silver.awards_history")
    merge_silver_current(spark, changes, "grants_platform.silver.awards_current")
    # Performance: compact + Z-order the hot access path
    spark.sql("OPTIMIZE grants_platform.silver.awards_current ZORDER BY (agency, award_id)")


if __name__ == "__main__":
    run(SparkSession.builder.getOrCreate())
