"""ETL pipeline — the write side of the lab.

Contract (called by the scheduler and the stage tests):

    run_etl(spark_session, input_file_dir, connections) -> None

`connections` is a dict with keys `paths`, `postgres`, `redis` — see
`pipeline/config.py` for how the scheduler and tests assemble it.

Prerequisite: `pipeline.migrate.migrate` has already prepared the analyst
store — this function assumes the schema is in place.

Invariants the stage tests enforce:
  - Incremental (stage 2): calling `run_etl` a second time over the same
    state must be a no-op — the tests drop new files between calls and
    expect only the new rows to be processed.
  - Idempotent (stage 3): the per-(day, hour) aggregate that the analyst
    query reads must match the ground truth computed directly from the
    parquet input, regardless of how many batches it arrived in.
  - Latency (stage 4): the two consumer queries in `pipeline.serving`
    must stay fast after this function returns — see the budgets in the
    stage-4 lesson.

See `stages/02-incremental-ingest/`, `stages/03-etl-analyst-store/`, and
`stages/04-backend-serving/` for the requirements that drive this module.
"""
from __future__ import annotations

import os

import shutil

from pyspark.sql import SparkSession

from pyspark.sql import functions as F


def run_etl(
    spark_session: SparkSession,
    input_file_dir: str,
    connections: dict,
) -> None:
    paths = connections["paths"]
    
    if not os.path.exists(input_file_dir):
        return
        
    files = [f for f in os.listdir(input_file_dir) if f.endswith(".parquet")]
    
    # Stage 2 requirement: If no new files exist, return immediately (no-op)
    if not files:
        return 
        
    os.makedirs(paths["in_process"], exist_ok=True)
    files_to_process = []
    
    for file_name in files:
        src_path = os.path.join(input_file_dir, file_name)
        dst_path = os.path.join(paths["in_process"], file_name)
        shutil.move(src_path, dst_path)
        files_to_process.append(dst_path)
        
    df = spark_session.read.parquet(paths["in_process"])
    
    # Renamed columns to exactly match the Postgres table schema
    agg_df = (
        df.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
          .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
          .groupBy("pickup_date", "pickup_hour", "PULocationID")
          .agg(F.round(F.sum("total_amount"), 2).alias("total_revenue"))
          .withColumnRenamed("PULocationID", "pickup_zone")
    )
    
    # Write aggregated data to Postgres Analyst Store
    pg = connections["postgres"]
    jdbc_url = pg.get("url") or f"jdbc:postgresql://{pg.get('host', 'spark-postgres')}:{pg.get('port', 5432)}/{pg.get('dbname', 'taxi')}"
    
    (agg_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "hourly_revenue") 
        .option("user", pg["user"])
        .option("password", pg.get("password", "spark"))
        .option("driver", pg.get("driver", "org.postgresql.Driver"))
        .mode("append") 
        .save())
    
    # Clean up: Move processed files to 'archive'
    os.makedirs(paths["archive"], exist_ok=True)
    for file_path in files_to_process:
        file_name = os.path.basename(file_path)
        archive_path = os.path.join(paths["archive"], file_name)
        shutil.move(file_path, archive_path)