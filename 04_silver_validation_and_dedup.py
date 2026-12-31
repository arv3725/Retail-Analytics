# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 4: Silver Layer - Validation, Quarantine and Deduplication
# MAGIC **Input:** `bronze_transactions` (from Step 3) plus the product reference data
# MAGIC **Output:** `silver_transactions` (valid, unique, typed), `quarantine_transactions` (rejected rows with reasons), `ctl_silver_ledger`
# MAGIC
# MAGIC Design:
# MAGIC - **Incremental by batch.** A run processes only Bronze batches that have no completed Silver ledger entry, in arrival order.
# MAGIC - **Hard rules** send a row to quarantine with one or more reason codes. **Soft flags** keep the row but mark it.
# MAGIC - **Deduplication happens twice, on a line key** (hash of basket, product, day, time, store, quantity, sales value):
# MAGIC   duplicates inside the batch are dropped, and an insert-only `MERGE` skips lines already in Silver (first delivery wins).
# MAGIC - **The MERGE condition includes a `week_no` range**, so Delta scans only the partitions the batch can overlap, not the whole table.
# MAGIC - **Crash safety:** same pattern as Bronze. Silver and quarantine rows of a batch with no completed ledger entry are removed before reprocessing.

# COMMAND ----------

import uuid, time
from datetime import datetime
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "dunnhumby"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

BRONZE, BRONZE_LEDGER = T("bronze_transactions"), T("ctl_batch_ledger")
BRONZE_PRODUCT, BRONZE_HH = T("bronze_product"), T("bronze_hh_demographic")
SILVER, QUAR, SILVER_LEDGER = T("silver_transactions"), T("quarantine_transactions"), T("ctl_silver_ledger")

ANCHOR = "2017-01-04"            # same synthetic date mapping as Step 2
REJECT_ZERO_SALES = False        # policy: a line with quantity > 0 and sales_value = 0 is VALID (flagged, not rejected)
EXTREME_QTY = 100                # soft flag threshold for unusually large quantities

SRC_COLS = ["household_key", "basket_id", "day", "product_id", "quantity", "sales_value", "store_id",
            "retail_disc", "trans_time", "week_no", "coupon_disc", "coupon_match_disc"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Reference dimensions into Bronze (snapshot load)
# MAGIC Product and household data are small and not incremental, so they are loaded as full snapshots.
# MAGIC Silver uses the product table to detect transactions that reference unknown products.

# COMMAND ----------

def read_dim(name):
    df = spark.read.option("header", True).csv(f"{RAW_PATH}/{name}.csv")
    return df.toDF(*[c.lower() for c in df.columns])

prod = (read_dim("product").withColumn("product_id", F.col("product_id").cast("int"))
        .withColumn("_source_file", F.col("_metadata.file_path")).withColumn("_ingested_at", F.current_timestamp()))
hh = (read_dim("hh_demographic").withColumn("household_key", F.col("household_key").cast("int"))
      .withColumn("_source_file", F.col("_metadata.file_path")).withColumn("_ingested_at", F.current_timestamp()))

prod.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(BRONZE_PRODUCT)
hh.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(BRONZE_HH)
print("product rows:", spark.table(BRONZE_PRODUCT).count(), "| household rows:", spark.table(BRONZE_HH).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Silver, quarantine and ledger tables
# MAGIC Silver is partitioned by `week_no` so the MERGE can prune partitions. At about 25k rows per week the files are small;
# MAGIC this is a deliberate trade-off for pruning, and should be noted as a limitation at this data scale.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  line_key BIGINT, household_key INT, basket_id BIGINT, product_id INT, store_id INT,
  day INT, week_no INT, trans_date DATE, trans_time INT, trans_ts TIMESTAMP,
  quantity INT, sales_value DECIMAL(10,2), retail_disc DECIMAL(10,2),
  coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2),
  dq_zero_sales BOOLEAN, dq_extreme_quantity BOOLEAN,
  _first_batch_id STRING, _silver_run_id STRING, _silver_loaded_at TIMESTAMP
) USING DELTA PARTITIONED BY (week_no)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUAR} (
  household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT,
  sales_value DECIMAL(10,2), store_id INT, retail_disc DECIMAL(10,2), trans_time INT,
  week_no INT, coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2),
  _batch_id STRING, reject_reasons STRING, primary_reason STRING,
  _quarantined_at TIMESTAMP, _silver_run_id STRING
) USING DELTA
""")

SLEDGER_DDL = ("batch_id STRING, status STRING, bronze_rows BIGINT, rejected_rows BIGINT, "
               "dup_within_batch BIGINT, dup_existing BIGINT, rows_inserted BIGINT, run_id STRING, "
               "started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE, merge_s DOUBLE, error STRING")
spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER_LEDGER} ({SLEDGER_DDL}) USING DELTA")

SILVER_COLS = ["line_key", "household_key", "basket_id", "product_id", "store_id", "day", "week_no",
               "trans_date", "trans_time", "trans_ts", "quantity", "sales_value", "retail_disc",
               "coupon_disc", "coupon_match_disc", "dq_zero_sales", "dq_extreme_quantity",
               "_first_batch_id", "_silver_run_id", "_silver_loaded_at"]
QUAR_COLS = SRC_COLS + ["_batch_id", "reject_reasons", "primary_reason", "_quarantined_at", "_silver_run_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validation rules
# MAGIC Every rule is null-aware. A row can fail several rules; all reason codes are kept (pipe-separated).

# COMMAND ----------

sales_rule = ("NON_POSITIVE_SALES", F.col("sales_value").isNull() | (F.col("sales_value") <= 0)) if REJECT_ZERO_SALES \
    else ("NEGATIVE_SALES", F.col("sales_value").isNull() | (F.col("sales_value") < 0))

RULES = [
    ("NULL_HOUSEHOLD_KEY", F.col("household_key").isNull()),
    ("NULL_BASKET_ID", F.col("basket_id").isNull()),
    ("NULL_PRODUCT_ID", F.col("product_id").isNull()),
    ("NULL_DAY_OR_WEEK", F.col("day").isNull() | F.col("week_no").isNull()),
    ("NON_POSITIVE_QUANTITY", F.col("quantity").isNull() | (F.col("quantity") <= 0)),
    sales_rule,
    ("INVALID_TIME", F.col("trans_time").isNull() | ~F.col("trans_time").between(0, 2359)
                     | ((F.col("trans_time") % 100) >= 60)),
    ("UNKNOWN_PRODUCT", F.col("product_id").isNotNull() & F.col("_p_id").isNull()),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Silver processing functions

# COMMAND ----------

def upsert(table, ddl, rec):
    fields = [f.split()[0] for f in ddl.split(", ")]
    spark.createDataFrame([tuple(rec.get(k) for k in fields)], ddl).createOrReplaceTempView("_upsert_src")
    spark.sql(f"""MERGE INTO {table} t USING _upsert_src s ON t.batch_id = s.batch_id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def recover_partial_silver():
    completed = {r["batch_id"] for r in spark.table(SILVER_LEDGER).filter("status = 'COMPLETED'")
                 .select("batch_id").collect()}
    in_silver = {r["_first_batch_id"] for r in spark.table(SILVER).select("_first_batch_id").distinct().collect()}
    in_quar = {r["_batch_id"] for r in spark.table(QUAR).select("_batch_id").distinct().collect()}
    partial = sorted((in_silver | in_quar) - completed)
    for b in partial:
        spark.sql(f"DELETE FROM {SILVER} WHERE _first_batch_id = '{b}'")
        spark.sql(f"DELETE FROM {QUAR} WHERE _batch_id = '{b}'")
    return partial


def process_pending(max_batches=None):
    run_id, run_t0 = uuid.uuid4().hex[:8], time.time()
    partial = recover_partial_silver()
    if partial:
        print("recovered partial Silver loads, removed rows for:", partial)

    bronze_done = {r["batch_id"] for r in spark.table(BRONZE_LEDGER).filter("status = 'LOADED'")
                   .select("batch_id").collect()}
    silver_done = {r["batch_id"] for r in spark.table(SILVER_LEDGER).filter("status = 'COMPLETED'")
                   .select("batch_id").collect()}
    pending = sorted(bronze_done - silver_done)
    if max_batches:
        pending = pending[:max_batches]
    print(f"run {run_id}: {len(bronze_done)} Bronze batches, {len(silver_done)} already in Silver, "
          f"{len(pending)} to process now")

    prod_ids = spark.table(BRONZE_PRODUCT).select(F.col("product_id").alias("_p_id")).distinct()

    for bid in pending:
        t0, started = time.time(), datetime.now()
        rec = {"batch_id": bid, "run_id": run_id, "started_at": started}
        try:
            b = (spark.table(BRONZE).filter(F.col("_batch_id") == bid)
                 .withColumn("line_key", F.xxhash64("basket_id", "product_id", "day", "trans_time",
                                                    "store_id", "quantity", "sales_value")))
            checked = (b.join(F.broadcast(prod_ids), F.col("product_id") == F.col("_p_id"), "left")
                       .withColumn("reject_reasons", F.concat_ws("|", *[F.when(c, F.lit(n)) for n, c in RULES])))
            is_valid = F.col("reject_reasons") == ""

            s = checked.agg(
                F.count(F.lit(1)).alias("n"),
                F.sum((~is_valid).cast("int")).alias("rejected"),
                F.countDistinct(F.when(is_valid, F.col("line_key"))).alias("distinct_valid"),
                F.min(F.when(is_valid, F.col("week_no"))).alias("lo"),
                F.max(F.when(is_valid, F.col("week_no"))).alias("hi"),
            ).first()
            n, rejected, distinct_valid = int(s["n"]), int(s["rejected"] or 0), int(s["distinct_valid"])
            valid_n = n - rejected
            dup_within = valid_n - distinct_valid
            inserted, merge_s = 0, 0.0

            if distinct_valid > 0:
                incoming = (checked.filter(is_valid)
                            .withColumn("trans_date", F.expr(f"date_add(DATE'{ANCHOR}', day - 1)"))
                            .withColumn("trans_ts", F.to_timestamp(F.concat_ws(" ",
                                        F.col("trans_date").cast("string"),
                                        F.format_string("%02d:%02d:00",
                                                        F.floor(F.col("trans_time") / 100).cast("int"),
                                                        (F.col("trans_time") % 100).cast("int")))))
                            .withColumn("dq_zero_sales", F.col("sales_value") == 0)
                            .withColumn("dq_extreme_quantity", F.col("quantity") > EXTREME_QTY)
                            .withColumn("_first_batch_id", F.lit(bid))
                            .withColumn("_silver_run_id", F.lit(run_id))
                            .withColumn("_silver_loaded_at", F.lit(started).cast("timestamp"))
                            .dropDuplicates(["line_key"]).select(*SILVER_COLS))
                incoming.createOrReplaceTempView("_silver_incoming")

                tm = time.time()
                res = spark.sql(f"""
                    MERGE INTO {SILVER} t USING _silver_incoming s
                    ON t.line_key = s.line_key AND t.week_no BETWEEN {int(s['lo'])} AND {int(s['hi'])}
                    WHEN NOT MATCHED THEN INSERT *""")
                inserted = int(res.first().asDict().get("num_inserted_rows", 0))
                merge_s = time.time() - tm

            if rejected > 0:
                (checked.filter(~is_valid)
                 .select(*SRC_COLS, F.lit(bid).alias("_batch_id"), "reject_reasons",
                         F.split("reject_reasons", "\\|")[0].alias("primary_reason"),
                         F.lit(started).cast("timestamp").alias("_quarantined_at"),
                         F.lit(run_id).alias("_silver_run_id"))
                 .select(*QUAR_COLS).write.mode("append").saveAsTable(QUAR))

            rec.update(status="COMPLETED", bronze_rows=n, rejected_rows=rejected, dup_within_batch=dup_within,
                       dup_existing=distinct_valid - inserted, rows_inserted=inserted, merge_s=merge_s)
        except Exception as e:
            rec.update(status="FAILED", error=str(e)[:500], duration_s=time.time() - t0, finished_at=datetime.now())
            upsert(SILVER_LEDGER, SLEDGER_DDL, rec)
            print(f"{bid}: FAILED - {str(e)[:200]}")
            break

        rec.update(finished_at=datetime.now(), duration_s=time.time() - t0)
        upsert(SILVER_LEDGER, SLEDGER_DDL, rec)
        print(f"{bid}: in={rec['bronze_rows']:>6,} rejected={rec['rejected_rows']:>5,} "
              f"dup_in_batch={rec['dup_within_batch']:>4,} dup_existing={rec['dup_existing']:>4,} "
              f"inserted={rec['rows_inserted']:>6,} merge={rec['merge_s']:.1f}s total={rec['duration_s']:.1f}s")

    elapsed = time.time() - run_t0
    print(f"run {run_id} finished: {len(pending)} batches in {elapsed:.1f}s wall-clock "
          f"({elapsed / max(len(pending), 1):.1f}s per batch incl. bookkeeping)")
    return pending

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Incremental runs

# COMMAND ----------

process_pending(max_batches=30)    # run 1: Bronze batches 0001-0030

# COMMAND ----------

display(spark.table(SILVER_LEDGER).orderBy("batch_id"))

# COMMAND ----------

process_pending()                  # run 2: everything remaining (0031-0102)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Verification against ground truth
# MAGIC Expected values are computed independently from the raw source file and the Step 2 fault manifest,
# MAGIC not from Bronze or Silver, so a mismatch points at a pipeline defect.

# COMMAND ----------

raw = spark.read.option("header", True).schema(
    "household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, sales_value DECIMAL(10,2), "
    "store_id INT, retail_disc DECIMAL(10,2), trans_time INT, week_no INT, coupon_disc DECIMAL(10,2), "
    "coupon_match_disc DECIMAL(10,2)").csv(f"{RAW_PATH}/transaction_data.csv")

sales_ok = "sales_value > 0" if REJECT_ZERO_SALES else "sales_value >= 0"
n_raw = raw.count()
nat_valid = raw.filter(f"quantity > 0 AND {sales_ok} AND trans_time BETWEEN 0 AND 2359 AND trans_time % 100 < 60").count()

man = {r["fault_type"]: r["count"] for r in spark.table(T("qa_fault_manifest")).groupBy("fault_type").count().collect()}
mutations = sum(v for k, v in man.items() if not k.startswith("DUP"))

exp = {
    "silver rows": nat_valid - mutations,
    "quarantine rows": (n_raw - nat_valid) + mutations,
    "dup dropped inside batch": man.get("DUP_WITHIN", 0),
    "dup skipped by MERGE (already in Silver)": man.get("DUP_CROSS", 0),
}
led = spark.table(SILVER_LEDGER).agg(F.sum("dup_within_batch").alias("w"), F.sum("dup_existing").alias("e"),
                                     F.sum("rows_inserted").alias("i"), F.sum("rejected_rows").alias("r")).first()
act = {
    "silver rows": spark.table(SILVER).count(),
    "quarantine rows": spark.table(QUAR).count(),
    "dup dropped inside batch": led["w"],
    "dup skipped by MERGE (already in Silver)": led["e"],
}
for k in exp:
    print(f"{k:42s} actual={act[k]:>10,}  expected={exp[k]:>10,}  {'OK' if act[k] == exp[k] else 'MISMATCH'}")

# COMMAND ----------

# Per-reason check: injected faults must match the manifest exactly; quantity/sales also include natural violations
base = spark.table(T("qa_source_baseline")).first()
reason_expected = {
    "NULL_HOUSEHOLD_KEY": man.get("NULL_HOUSEHOLD", 0),
    "NULL_BASKET_ID": man.get("NULL_BASKET", 0),
    "NULL_PRODUCT_ID": man.get("NULL_PRODUCT", 0),
    "INVALID_TIME": man.get("BAD_TIME", 0),
    "UNKNOWN_PRODUCT": man.get("ORPHAN_PRODUCT", 0),
    "NON_POSITIVE_QUANTITY": man.get("NEG_QUANTITY", 0) + base["qty_le_0"],
    ("NON_POSITIVE_SALES" if REJECT_ZERO_SALES else "NEGATIVE_SALES"):
        man.get("NEG_SALES", 0) + (base["sales_le_0"] if REJECT_ZERO_SALES else 0),
}
q = spark.table(QUAR)
for reason, e in reason_expected.items():
    a = q.filter(F.col("reject_reasons").contains(reason)).count()
    print(f"{reason:24s} actual={a:>8,}  expected={e:>8,}  {'OK' if a == e else 'MISMATCH'}")

# COMMAND ----------

# Silver integrity: unique line_key, no hash collisions, calendar consistency, per-batch accounting identity
s = spark.table(SILVER)
print("Silver rows:", s.count(), "| distinct line_key:", s.select("line_key").distinct().count(),
      "| distinct 7-column key:", s.select("basket_id", "product_id", "day", "trans_time", "store_id",
                                           "quantity", "sales_value").distinct().count())
cal = spark.table(T("ref_day_calendar")).select("day", F.col("trans_date").alias("cal_date"), F.col("week_no").alias("cal_week"))
print("rows whose date/week disagree with ref_day_calendar:",
      s.join(cal, "day").filter("trans_date <> cal_date OR week_no <> cal_week").count())
print("ledger rows violating rejected + dup_in_batch + dup_existing + inserted = bronze_rows:",
      spark.table(SILVER_LEDGER).filter("rejected_rows + dup_within_batch + dup_existing + rows_inserted <> bronze_rows").count())

# COMMAND ----------

display(q.groupBy("primary_reason").count().orderBy(F.desc("count")))

# COMMAND ----------

display(s.agg(F.sum(F.col("dq_zero_sales").cast("int")).alias("zero_sales_flagged"),
              F.sum(F.col("dq_extreme_quantity").cast("int")).alias(f"quantity_over_{EXTREME_QTY}_flagged")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Idempotency and crash-recovery tests

# COMMAND ----------

before = (spark.table(SILVER).count(), spark.table(QUAR).count())
processed = process_pending()
after = (spark.table(SILVER).count(), spark.table(QUAR).count())
print("batches processed:", len(processed), "| (silver, quarantine) before/after:", before, after, "| unchanged:", before == after)

# COMMAND ----------

# Simulate a crash on batch 0005: Silver/quarantine rows exist but the ledger entry is lost
before = (spark.table(SILVER).count(), spark.table(QUAR).count())
spark.sql(f"DELETE FROM {SILVER_LEDGER} WHERE batch_id = '0005'")
processed = process_pending()
after = (spark.table(SILVER).count(), spark.table(QUAR).count())
print("reprocessed:", processed, "| (silver, quarantine) before/after:", before, after, "| unchanged:", before == after)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste back: the product/household row counts, the batch log lines of a few runs (including wall-clock summaries),
# MAGIC the three verification blocks (totals, per-reason, integrity), the primary-reason table, the flag counts,
# MAGIC and the idempotency and crash-recovery lines.

# COMMAND ----------

s = spark.table(SILVER)
p = spark.table(BRONZE_PRODUCT).select("product_id", "department")
display(s.filter("dq_extreme_quantity").join(p, "product_id", "left").groupBy("department")
        .agg(F.count("*").alias("lines"), F.round(F.avg("quantity")).alias("avg_qty"),
             F.round(F.avg("sales_value"), 2).alias("avg_sales")).orderBy(F.desc("lines")))

# COMMAND ----------

