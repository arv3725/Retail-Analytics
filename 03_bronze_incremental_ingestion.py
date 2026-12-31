# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 3: Bronze Layer - Incremental Ingestion with Batch Ledger
# MAGIC **Input:** weekly batch folders in the `landing` volume (from Step 2)
# MAGIC **Output:** `bronze_transactions` (append-only Delta) and `ctl_batch_ledger` (one row per delivery)
# MAGIC
# MAGIC Design:
# MAGIC - **Bronze is append-only and faithful to the source**: no cleaning, plus lineage columns (`_batch_id`, `_source_file`, `_run_id`, `_ingested_at`).
# MAGIC - **A ledger records every delivery.** A run processes only batches that are not yet in the ledger, in arrival order.
# MAGIC - **Batch-level duplicate guard:** each batch gets a content fingerprint (order-independent hash of its rows). A delivery whose fingerprint matches an already-loaded batch is recorded as `SKIPPED_DUPLICATE_CONTENT` and not loaded.
# MAGIC - **Crash safety:** Delta cannot commit two tables atomically, so Bronze rows are written first and the ledger entry last. At the start of each run, Bronze rows with no completed ledger entry are treated as partial loads and removed before reloading.
# MAGIC - **Row-level duplicates are NOT removed here.** They stay in Bronze and are handled in Silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog `workspace`; select * from `dunnhumby`.`ctl_batch_ledger` limit 100;

# COMMAND ----------

import uuid, time
from datetime import datetime
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "dunnhumby"
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing/transactions"
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_transactions"
LEDGER = f"{CATALOG}.{SCHEMA}.ctl_batch_ledger"

SCHEMA_DDL = ("household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, "
              "sales_value DECIMAL(10,2), store_id INT, retail_disc DECIMAL(10,2), trans_time INT, "
              "week_no INT, coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2)")
SRC_COLS = ["household_key", "basket_id", "day", "product_id", "quantity", "sales_value", "store_id",
            "retail_disc", "trans_time", "week_no", "coupon_disc", "coupon_match_disc"]
BRONZE_COLS = SRC_COLS + ["_corrupt_record", "_batch_id", "_source_file", "_run_id", "_ingested_at"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create tables
# MAGIC Schema is enforced by Delta: a write whose columns or types do not match fails instead of silently changing the table.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE} (
  household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT,
  sales_value DECIMAL(10,2), store_id INT, retail_disc DECIMAL(10,2), trans_time INT,
  week_no INT, coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2),
  _corrupt_record STRING, _batch_id STRING, _source_file STRING,
  _run_id STRING, _ingested_at TIMESTAMP
) USING DELTA
""")

LEDGER_DDL = ("batch_id STRING, status STRING, source_path STRING, row_count BIGINT, corrupt_rows BIGINT, "
              "content_fingerprint STRING, duplicate_of STRING, rows_loaded BIGINT, run_id STRING, "
              "started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE, error STRING")
LEDGER_FIELDS = [f.split()[0] for f in LEDGER_DDL.split(", ")]

spark.sql(f"CREATE TABLE IF NOT EXISTS {LEDGER} ({LEDGER_DDL}) USING DELTA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Ingestion functions

# COMMAND ----------

def read_batch(path):
    """Read one batch folder with the enforced schema. Malformed lines go to _corrupt_record."""
    return (spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(SCHEMA_DDL + ", _corrupt_record STRING")
            .csv(path))


def batch_stats(df):
    """Row count, corrupt-row count and an order-independent content fingerprint, in one pass."""
    row = df.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.sum(F.col("_corrupt_record").isNotNull().cast("int")).alias("corrupt_rows"),
        F.md5(F.concat_ws(",", F.sort_array(
            F.collect_list(F.xxhash64(*SRC_COLS).cast("string"))))).alias("fingerprint"),
    ).first()
    return int(row["row_count"]), int(row["corrupt_rows"] or 0), row["fingerprint"]


def upsert_ledger(rec):
    df = spark.createDataFrame([tuple(rec.get(k) for k in LEDGER_FIELDS)], LEDGER_DDL)
    df.createOrReplaceTempView("_ledger_update")
    spark.sql(f"""MERGE INTO {LEDGER} t USING _ledger_update s ON t.batch_id = s.batch_id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def recover_partial_loads():
    """Remove Bronze rows of batches that never got a completed ledger entry (e.g. a crashed run)."""
    completed = {r["batch_id"] for r in spark.table(LEDGER)
                 .filter("status IN ('LOADED','SKIPPED_DUPLICATE_CONTENT')").select("batch_id").collect()}
    in_bronze = {r["_batch_id"] for r in spark.table(BRONZE).select("_batch_id").distinct().collect()}
    partial = sorted(in_bronze - completed)
    for b in partial:
        spark.sql(f"DELETE FROM {BRONZE} WHERE _batch_id = '{b}'")
    return partial


def ingest_pending(max_batches=None):
    run_id = uuid.uuid4().hex[:8]
    partial = recover_partial_loads()
    if partial:
        print("recovered partial loads, removed Bronze rows for:", partial)

    ledger = spark.table(LEDGER)
    done = {r["batch_id"] for r in ledger.filter("status IN ('LOADED','SKIPPED_DUPLICATE_CONTENT')")
            .select("batch_id").collect()}
    seen_fp = {r["content_fingerprint"]: r["batch_id"] for r in ledger.filter("status = 'LOADED'")
               .select("content_fingerprint", "batch_id").collect()}

    folders = sorted(f.name.split("=")[1].strip("/") for f in dbutils.fs.ls(LANDING)
                     if f.name.startswith("batch_id="))
    pending = [b for b in folders if b not in done]
    if max_batches:
        pending = pending[:max_batches]
    print(f"run {run_id}: {len(folders)} batches in landing, {len(done)} already processed, "
          f"{len(pending)} to process now")

    for bid in pending:
        path = f"{LANDING}/batch_id={bid}"
        t0, started = time.time(), datetime.now()
        rec = {"batch_id": bid, "source_path": path, "run_id": run_id, "started_at": started}
        try:
            df = read_batch(path)
            n, corrupt, fp = batch_stats(df)
            rec.update(row_count=n, corrupt_rows=corrupt, content_fingerprint=fp)

            if fp in seen_fp:
                rec.update(status="SKIPPED_DUPLICATE_CONTENT", duplicate_of=seen_fp[fp], rows_loaded=0)
            else:
                (df.select(*SRC_COLS, "_corrupt_record",
                           F.lit(bid).alias("_batch_id"),
                           F.col("_metadata.file_path").alias("_source_file"),
                           F.lit(run_id).alias("_run_id"),
                           F.current_timestamp().alias("_ingested_at"))
                 .select(*BRONZE_COLS)
                 .write.mode("append").saveAsTable(BRONZE))
                seen_fp[fp] = bid
                rec.update(status="LOADED", rows_loaded=n)
        except Exception as e:
            rec.update(status="FAILED", error=str(e)[:500], rows_loaded=0)
            rec.update(finished_at=datetime.now(), duration_s=time.time() - t0)
            upsert_ledger(rec)
            print(f"{bid}: FAILED - {str(e)[:200]}")
            break

        rec.update(finished_at=datetime.now(), duration_s=time.time() - t0)
        upsert_ledger(rec)
        print(f"{bid}: {rec['status']:27s} rows={rec['row_count']:>7,} loaded={rec['rows_loaded']:>7,} "
              f"{rec['duration_s']:.1f}s")
    return pending

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Incremental runs
# MAGIC Each call below is one job run. Run the first cell, inspect the ledger, then run the next.
# MAGIC The runs deliberately stop partway so the "only new batches" behaviour is visible.

# COMMAND ----------

ingest_pending(max_batches=30)     # run 1: batches 0001-0030

# COMMAND ----------

display(spark.table(LEDGER).orderBy("batch_id"))

# COMMAND ----------

# MAGIC %sql
# MAGIC use catalog `workspace`; select * from `dunnhumby`.`ctl_batch_ledger` limit 100;

# COMMAND ----------

ingest_pending(max_batches=30)     # run 2: batches 0031-0060 (picks up where run 1 stopped)

# COMMAND ----------

ingest_pending()                   # run 3: everything remaining, including late (0050/0051) and replay (0103)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verification

# COMMAND ----------

display(spark.table(LEDGER).groupBy("status").agg(F.count("*").alias("batches"),
                                                  F.sum("rows_loaded").alias("rows_loaded")))

# COMMAND ----------

# The replayed delivery must be recognised by content, not by name
display(spark.table(LEDGER).filter("status <> 'LOADED'"))

# COMMAND ----------

plan = spark.table(f"{CATALOG}.{SCHEMA}.qa_delivery_plan")
expected = plan.filter("kind <> 'REPLAY'").agg(F.sum("delivered_rows")).first()[0]
n_bronze = spark.table(BRONZE).count()
print("Bronze rows:", n_bronze, "| expected (all deliveries except the replay):", expected, "| match:", n_bronze == expected)

mismatch = spark.table(LEDGER).join(plan, "batch_id").filter("row_count <> delivered_rows").count()
print("batches whose ledger row_count differs from the delivery plan:", mismatch)
print("corrupt rows in Bronze:", spark.table(BRONZE).filter("_corrupt_record IS NOT NULL").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Out-of-order arrival
# MAGIC Weeks 50 and 51 were swapped. The dominant `week_no` in each batch shows the order the data actually arrived in
# MAGIC (small counts of other weeks are duplicate copies re-delivered later).

# COMMAND ----------

display(spark.table(BRONZE).groupBy("_batch_id", "week_no").count()
        .filter("_batch_id BETWEEN '0049' AND '0053' AND count > 1000")
        .orderBy("_batch_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Idempotency test: rerun with nothing new
# MAGIC Expected: 0 batches processed and an unchanged Bronze row count.

# COMMAND ----------

before = spark.table(BRONZE).count()
processed = ingest_pending()
after = spark.table(BRONZE).count()
print("batches processed:", len(processed), "| Bronze rows before/after:", before, after, "| unchanged:", before == after)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Crash-recovery test
# MAGIC Simulates a run that wrote Bronze rows for batch 0005 but died before recording it in the ledger.
# MAGIC Expected: the rerun removes the partial rows, reloads batch 0005 once, and the Bronze count is unchanged.

# COMMAND ----------

before = spark.table(BRONZE).count()
spark.sql(f"DELETE FROM {LEDGER} WHERE batch_id = '0005'")
processed = ingest_pending()
after = spark.table(BRONZE).count()
print("reprocessed:", processed, "| Bronze rows before/after:", before, after, "| unchanged:", before == after)

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {BRONZE}")
        .select("version", "timestamp", "operation", "operationMetrics").limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste back: ledger status summary, the skipped delivery row, the Bronze verification lines,
# MAGIC the out-of-order table, the idempotency and crash-recovery lines, and per-batch durations
# MAGIC (the `duration_s` column of the ledger) for the first and last few batches.

# COMMAND ----------

display(spark.table(LEDGER).filter("batch_id IN ('0001','0002','0003','0050','0100','0101','0102')"))

# COMMAND ----------


