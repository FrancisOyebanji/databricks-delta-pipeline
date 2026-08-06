"""Bronze ingestion — Databricks Auto Loader (structured streaming) into Delta.

Production Databricks/PySpark code. Ingests the landing-zone CDC files as a
streaming source with schema inference/evolution and an exactly-once checkpoint,
appending raw change records to a Delta bronze table. The local mirror in
src/lakehouse.py reproduces this behavior on DuckDB for offline testing.

Not executed in this repo's CI (no Spark cluster); this is the deployment target.
Run on Databricks:  spark-submit / notebook task in resources/workflow.yml
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

CDC_SCHEMA = T.StructType([
    T.StructField("award_id", T.StringType()),
    T.StructField("agency", T.StringType()),
    T.StructField("program", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("recipient_id", T.StringType()),
    T.StructField("op", T.StringType()),
    T.StructField("cdc_ts", T.StringType()),
])


def ingest_bronze(spark: SparkSession, landing_path: str, bronze_table: str, checkpoint: str):
    stream = (spark.readStream
        .format("cloudFiles")                       # Databricks Auto Loader
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", checkpoint + "/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .schema(CDC_SCHEMA)
        .load(landing_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path")))

    (stream.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint)   # exactly-once, idempotent
        .outputMode("append")
        .trigger(availableNow=True)                 # incremental micro-batch
        .toTable(bronze_table))


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    ingest_bronze(spark, "/Volumes/grants_platform/bronze/landing",
                  "grants_platform.bronze.awards_cdc",
                  "/Volumes/grants_platform/bronze/_checkpoints/awards_cdc")
