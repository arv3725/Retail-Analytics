# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 6: Benchmark - Incremental Pipeline versus Full Refresh
# MAGIC **Question:** after each weekly delivery, how much work and time does it take to bring Silver and Gold up to date
# MAGIC with the incremental pipeline, compared with rebuilding everything from all deliveries received so far?
# MAGIC
# MAGIC Method:
# MAGIC - Everything runs in a separate schema (`dunnhumby_bench`), so the verified tables from Steps 3 to 5 are not touched.
# MAGIC - **Incremental side:** the Step 3, 4 and 5 logic (Bronze ledger and fingerprint, Silver rules and MERGE, Gold partition recompute), run **one delivery per run**, timed end to end including ledger commits.
# MAGIC - **Full-refresh side:** at each checkpoint, read all deliveries 1..k, apply the same rules, de-duplicate on the line key, and rebuild Silver, quarantine and the three Gold tables from scratch. Repeated 3 times; the median is used.
# MAGIC - **Equality:** at every checkpoint both sides must produce identical Silver, quarantine and Gold results (row count plus checksum). At the last checkpoint an exact row-by-row comparison is also run.
# MAGIC - **Work metrics** (rows read) are recorded next to elapsed time, because timings on shared serverless compute are noisy.
# MAGIC - The notebook is **resumable**: run one checkpoint cell at a time, and rerun any cell safely.

# COMMAND ----------

import time, io, contextlib, uuid, statistics
from datetime import datetime
from pyspark.sql import functions as F

CATALOG, SRC, B = "workspace", "dunnhumby", "dunnhumby_bench"
assert B != SRC
LANDING = f"/Volumes/{CATALOG}/{SRC}/landing/transactions"
tb = lambda n: f"{CATALOG}.{B}.{n}"
ts = lambda n: f"{CATALOG}.{SRC}.{n}"

BRONZE, LEDGER = tb("bronze_transactions"), tb("ctl_batch_ledger")
SILVER, QUAR, SILVER_LEDGER = tb("silver_transactions"), tb("quarantine_transactions"), tb("ctl_silver_ledger")
GOLD_DAILY, GOLD_PRODUCT, GOLD_CATEGORY = tb("gold_daily_sales"), tb("gold_product_sales_weekly"), tb("gold_category_sales_weekly")
GOLD_LEDGER, DIM_HH = tb("ctl_gold_ledger"), tb("gold_dim_household")
FULL_SILVER, FULL_QUAR, FULL_DIM_HH = tb("full_silver"), tb("full_quarantine"), tb("full_dim_household")
FULL_DAILY, FULL_PRODUCT, FULL_CATEGORY = tb("full_gold_daily_sales"), tb("full_gold_product_sales_weekly"), tb("full_gold_category_sales_weekly")
INC_TIMING, CKPT = tb("bench_inc_timing"), tb("bench_checkpoints")
SRC_PRODUCT, SRC_HH, DIM_PRODUCT = ts("bronze_product"), ts("bronze_hh_demographic"), ts("gold_dim_product")

ANCHOR = "2017-01-04"
REJECT_ZERO_SALES = False
EXTREME_QTY = 100
CHECKPOINTS = [1, 5, 10, 20, 40, 60, 80, 103]   # 103 = all 102 weekly batches plus the replayed delivery
REPEATS = 3
RESET = False                                     # True drops the benchmark schema and starts over

SRC_COLS = ["household_key", "basket_id", "day", "product_id", "quantity", "sales_value", "store_id",
            "retail_disc", "trans_time", "week_no", "coupon_disc", "coupon_match_disc"]
SCHEMA_DDL = ("household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, "
              "sales_value DECIMAL(10,2), store_id INT, retail_disc DECIMAL(10,2), trans_time INT, "
              "week_no INT, coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2)")
BRONZE_COLS = SRC_COLS + ["_corrupt_record", "_batch_id", "_source_file", "_run_id", "_ingested_at"]
COMMON_COLS = ["line_key", "household_key", "basket_id", "product_id", "store_id", "day", "week_no", "trans_date",
               "trans_time", "trans_ts", "quantity", "sales_value", "retail_disc", "coupon_disc",
               "coupon_match_disc", "dq_zero_sales", "dq_extreme_quantity"]
SILVER_COLS = COMMON_COLS + ["_first_batch_id", "_silver_run_id", "_silver_loaded_at"]
QUAR_COLS = SRC_COLS + ["_batch_id", "reject_reasons", "primary_reason", "_quarantined_at", "_silver_run_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create the benchmark schema and tables

# COMMAND ----------

if RESET:
    spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{B} CASCADE")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{B}")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {BRONZE} (
  household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, sales_value DECIMAL(10,2),
  store_id INT, retail_disc DECIMAL(10,2), trans_time INT, week_no INT, coupon_disc DECIMAL(10,2),
  coupon_match_disc DECIMAL(10,2), _corrupt_record STRING, _batch_id STRING, _source_file STRING,
  _run_id STRING, _ingested_at TIMESTAMP) USING DELTA""")
LEDGER_DDL = ("batch_id STRING, status STRING, source_path STRING, row_count BIGINT, corrupt_rows BIGINT, "
              "content_fingerprint STRING, duplicate_of STRING, rows_loaded BIGINT, run_id STRING, "
              "started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE, error STRING")
spark.sql(f"CREATE TABLE IF NOT EXISTS {LEDGER} ({LEDGER_DDL}) USING DELTA")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
  line_key BIGINT, household_key INT, basket_id BIGINT, product_id INT, store_id INT, day INT, week_no INT,
  trans_date DATE, trans_time INT, trans_ts TIMESTAMP, quantity INT, sales_value DECIMAL(10,2),
  retail_disc DECIMAL(10,2), coupon_disc DECIMAL(10,2), coupon_match_disc DECIMAL(10,2),
  dq_zero_sales BOOLEAN, dq_extreme_quantity BOOLEAN, _first_batch_id STRING, _silver_run_id STRING,
  _silver_loaded_at TIMESTAMP) USING DELTA PARTITIONED BY (week_no)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {QUAR} (
  household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, sales_value DECIMAL(10,2),
  store_id INT, retail_disc DECIMAL(10,2), trans_time INT, week_no INT, coupon_disc DECIMAL(10,2),
  coupon_match_disc DECIMAL(10,2), _batch_id STRING, reject_reasons STRING, primary_reason STRING,
  _quarantined_at TIMESTAMP, _silver_run_id STRING) USING DELTA""")
SLEDGER_DDL = ("batch_id STRING, status STRING, bronze_rows BIGINT, rejected_rows BIGINT, "
               "dup_within_batch BIGINT, dup_existing BIGINT, rows_inserted BIGINT, run_id STRING, "
               "started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE, merge_s DOUBLE, error STRING")
spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER_LEDGER} ({SLEDGER_DDL}) USING DELTA")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {GOLD_DAILY} (trans_date DATE, day INT, revenue DECIMAL(18,2),
  total_discount DECIMAL(18,2), line_items BIGINT, baskets BIGINT, active_households BIGINT, units_sold BIGINT,
  zero_sales_lines BIGINT, week_no INT) USING DELTA PARTITIONED BY (week_no)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {GOLD_PRODUCT} (product_id INT, revenue DECIMAL(18,2), line_items BIGINT,
  baskets BIGINT, units_sold BIGINT, week_no INT) USING DELTA PARTITIONED BY (week_no)""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {GOLD_CATEGORY} (department STRING, commodity_desc STRING,
  revenue DECIMAL(18,2), line_items BIGINT, baskets BIGINT, products_sold BIGINT, units_sold BIGINT, week_no INT)
  USING DELTA PARTITIONED BY (week_no)""")
GLEDGER_DDL = ("batch_id STRING, status STRING, weeks_recomputed STRING, run_id STRING, "
               "started_at TIMESTAMP, finished_at TIMESTAMP, run_seconds DOUBLE")
spark.sql(f"CREATE TABLE IF NOT EXISTS {GOLD_LEDGER} ({GLEDGER_DDL}) USING DELTA")

TIMING_DDL = "batch_seq INT, bronze_s DOUBLE, silver_s DOUBLE, gold_s DOUBLE, total_s DOUBLE, run_at TIMESTAMP"
spark.sql(f"CREATE TABLE IF NOT EXISTS {INC_TIMING} ({TIMING_DDL}) USING DELTA")
CKPT_DDL = ("k INT, full_median_s DOUBLE, full_min_s DOUBLE, full_max_s DOUBLE, full_silver_s DOUBLE, "
            "full_gold_s DOUBLE, inc_batch_s DOUBLE, inc_last5_median_s DOUBLE, rows_landing_inc BIGINT, "
            "rows_landing_full BIGINT, gold_rows_inc BIGINT, gold_rows_full BIGINT, silver_rows BIGINT, "
            "quarantine_rows BIGINT, silver_equal BOOLEAN, quarantine_equal BOOLEAN, gold_equal BOOLEAN, "
            "strong_check BOOLEAN, evaluated_at TIMESTAMP")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CKPT} ({CKPT_DDL}) USING DELTA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Shared logic: validation rules, Silver columns, Gold queries and dimension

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


def validate(df, prod_ids):
    d = df.withColumn("line_key", F.xxhash64("basket_id", "product_id", "day", "trans_time", "store_id",
                                             "quantity", "sales_value"))
    return (d.join(F.broadcast(prod_ids), F.col("product_id") == F.col("_p_id"), "left")
            .withColumn("reject_reasons", F.concat_ws("|", *[F.when(c, F.lit(n)) for n, c in RULES])))


def derive(df):
    return (df.withColumn("trans_date", F.expr(f"date_add(DATE'{ANCHOR}', day - 1)"))
            .withColumn("trans_ts", F.to_timestamp(F.concat_ws(" ", F.col("trans_date").cast("string"),
                        F.format_string("%02d:%02d:00", F.floor(F.col("trans_time") / 100).cast("int"),
                                        (F.col("trans_time") % 100).cast("int")))))
            .withColumn("dq_zero_sales", F.col("sales_value") == 0)
            .withColumn("dq_extreme_quantity", F.col("quantity") > EXTREME_QTY))


def build_dim_household(silver_table, target):
    hh = spark.table(SRC_HH).drop("_source_file", "_ingested_at").withColumn("has_demographics", F.lit(True))
    dem_cols = [c for c in hh.columns if c not in ("household_key", "has_demographics")]
    (spark.table(silver_table).select("household_key").distinct().join(hh, "household_key", "left")
     .fillna({"has_demographics": False}).fillna("Unknown", subset=dem_cols)
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(target))


Q_DAILY = """
SELECT s.trans_date, s.day, CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue,
       CAST(SUM(s.retail_disc + s.coupon_disc + s.coupon_match_disc) AS DECIMAL(18,2)) AS total_discount,
       COUNT(*) AS line_items, COUNT(DISTINCT s.basket_id) AS baskets,
       COUNT(DISTINCT s.household_key) AS active_households,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold,
       SUM(CASE WHEN s.dq_zero_sales THEN 1 ELSE 0 END) AS zero_sales_lines, s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE {pred} GROUP BY s.trans_date, s.day, s.week_no"""
Q_PRODUCT = """
SELECT s.product_id, CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue, COUNT(*) AS line_items,
       COUNT(DISTINCT s.basket_id) AS baskets,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold, s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE {pred} GROUP BY s.product_id, s.week_no"""
Q_CATEGORY = """
SELECT p.department, p.commodity_desc, CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue, COUNT(*) AS line_items,
       COUNT(DISTINCT s.basket_id) AS baskets, COUNT(DISTINCT s.product_id) AS products_sold,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold, s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE {pred} GROUP BY p.department, p.commodity_desc, s.week_no"""


def upsert_many(table, ddl, recs):
    fields = [f.split()[0] for f in ddl.split(", ")]
    spark.createDataFrame([tuple(r.get(k) for k in fields) for r in recs], ddl).createOrReplaceTempView("_upsert_src")
    spark.sql(f"""MERGE INTO {table} t USING _upsert_src s ON t.batch_id = s.batch_id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Incremental pipeline (Steps 3, 4 and 5 logic, unchanged apart from table names)

# COMMAND ----------

def read_batch(path):
    return (spark.read.option("header", True).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(SCHEMA_DDL + ", _corrupt_record STRING").csv(path))


def batch_stats(df):
    row = df.agg(F.count(F.lit(1)).alias("row_count"),
                 F.sum(F.col("_corrupt_record").isNotNull().cast("int")).alias("corrupt_rows"),
                 F.md5(F.concat_ws(",", F.sort_array(F.collect_list(F.xxhash64(*SRC_COLS).cast("string")))))
                 .alias("fingerprint")).first()
    return int(row["row_count"]), int(row["corrupt_rows"] or 0), row["fingerprint"]


def ingest_pending(max_batches=None):
    run_id = uuid.uuid4().hex[:8]
    completed = {r["batch_id"] for r in spark.table(LEDGER).filter("status IN ('LOADED','SKIPPED_DUPLICATE_CONTENT')")
                 .select("batch_id").collect()}
    in_bronze = {r["_batch_id"] for r in spark.table(BRONZE).select("_batch_id").distinct().collect()}
    for b in sorted(in_bronze - completed):
        spark.sql(f"DELETE FROM {BRONZE} WHERE _batch_id = '{b}'")
    seen_fp = {r["content_fingerprint"]: r["batch_id"] for r in spark.table(LEDGER).filter("status = 'LOADED'")
               .select("content_fingerprint", "batch_id").collect()}
    folders = sorted(f.name.split("=")[1].strip("/") for f in dbutils.fs.ls(LANDING) if f.name.startswith("batch_id="))
    pending = [b for b in folders if b not in completed]
    if max_batches:
        pending = pending[:max_batches]
    for bid in pending:
        t0, started, path = time.time(), datetime.now(), f"{LANDING}/batch_id={bid}"
        rec = {"batch_id": bid, "source_path": path, "run_id": run_id, "started_at": started}
        df = read_batch(path)
        n, corrupt, fp = batch_stats(df)
        rec.update(row_count=n, corrupt_rows=corrupt, content_fingerprint=fp)
        if fp in seen_fp:
            rec.update(status="SKIPPED_DUPLICATE_CONTENT", duplicate_of=seen_fp[fp], rows_loaded=0)
        else:
            (df.select(*SRC_COLS, "_corrupt_record", F.lit(bid).alias("_batch_id"),
                       F.col("_metadata.file_path").alias("_source_file"), F.lit(run_id).alias("_run_id"),
                       F.current_timestamp().alias("_ingested_at")).select(*BRONZE_COLS)
             .write.mode("append").saveAsTable(BRONZE))
            rec.update(status="LOADED", rows_loaded=n)
        rec.update(finished_at=datetime.now(), duration_s=time.time() - t0)
        upsert_many(LEDGER, LEDGER_DDL, [rec])
    return pending


def process_pending(max_batches=None):
    run_id = uuid.uuid4().hex[:8]
    completed = {r["batch_id"] for r in spark.table(SILVER_LEDGER).filter("status = 'COMPLETED'")
                 .select("batch_id").collect()}
    in_silver = {r["_first_batch_id"] for r in spark.table(SILVER).select("_first_batch_id").distinct().collect()}
    in_quar = {r["_batch_id"] for r in spark.table(QUAR).select("_batch_id").distinct().collect()}
    for b in sorted((in_silver | in_quar) - completed):
        spark.sql(f"DELETE FROM {SILVER} WHERE _first_batch_id = '{b}'")
        spark.sql(f"DELETE FROM {QUAR} WHERE _batch_id = '{b}'")
    bronze_done = {r["batch_id"] for r in spark.table(LEDGER).filter("status = 'LOADED'").select("batch_id").collect()}
    pending = sorted(bronze_done - completed)
    if max_batches:
        pending = pending[:max_batches]
    prod_ids = spark.table(SRC_PRODUCT).select(F.col("product_id").alias("_p_id")).distinct()
    for bid in pending:
        t0, started = time.time(), datetime.now()
        rec = {"batch_id": bid, "run_id": run_id, "started_at": started}
        checked = validate(spark.table(BRONZE).filter(F.col("_batch_id") == bid), prod_ids)
        is_valid = F.col("reject_reasons") == ""
        s = checked.agg(F.count(F.lit(1)).alias("n"), F.sum((~is_valid).cast("int")).alias("rejected"),
                        F.countDistinct(F.when(is_valid, F.col("line_key"))).alias("distinct_valid"),
                        F.min(F.when(is_valid, F.col("week_no"))).alias("lo"),
                        F.max(F.when(is_valid, F.col("week_no"))).alias("hi")).first()
        n, rejected, distinct_valid = int(s["n"]), int(s["rejected"] or 0), int(s["distinct_valid"])
        inserted, merge_s = 0, 0.0
        if distinct_valid > 0:
            (derive(checked.filter(is_valid)).withColumn("_first_batch_id", F.lit(bid))
             .withColumn("_silver_run_id", F.lit(run_id))
             .withColumn("_silver_loaded_at", F.lit(started).cast("timestamp"))
             .dropDuplicates(["line_key"]).select(*SILVER_COLS).createOrReplaceTempView("_silver_incoming"))
            tm = time.time()
            res = spark.sql(f"""MERGE INTO {SILVER} t USING _silver_incoming s
                ON t.line_key = s.line_key AND t.week_no BETWEEN {int(s['lo'])} AND {int(s['hi'])}
                WHEN NOT MATCHED THEN INSERT *""")
            inserted = int(res.first().asDict().get("num_inserted_rows", 0))
            merge_s = time.time() - tm
        if rejected > 0:
            (checked.filter(~is_valid).select(*SRC_COLS, F.lit(bid).alias("_batch_id"), "reject_reasons",
                F.split("reject_reasons", "\\|")[0].alias("primary_reason"),
                F.lit(started).cast("timestamp").alias("_quarantined_at"), F.lit(run_id).alias("_silver_run_id"))
             .select(*QUAR_COLS).write.mode("append").saveAsTable(QUAR))
        rec.update(status="COMPLETED", bronze_rows=n, rejected_rows=rejected, dup_within_batch=n - rejected - distinct_valid,
                   dup_existing=distinct_valid - inserted, rows_inserted=inserted, merge_s=merge_s,
                   finished_at=datetime.now(), duration_s=time.time() - t0)
        upsert_many(SILVER_LEDGER, SLEDGER_DDL, [rec])
    return pending


def refresh_gold(max_batches=None):
    run_id, t0, started = uuid.uuid4().hex[:8], time.time(), datetime.now()
    silver_done = {r["batch_id"] for r in spark.table(SILVER_LEDGER).filter("status = 'COMPLETED'")
                   .select("batch_id").collect()}
    gold_done = {r["batch_id"] for r in spark.table(GOLD_LEDGER).filter("status = 'COMPLETED'")
                 .select("batch_id").collect()}
    pending = sorted(silver_done - gold_done)
    if max_batches:
        pending = pending[:max_batches]
    if not pending:
        return []
    build_dim_household(SILVER, DIM_HH)
    by_batch = {r["_first_batch_id"]: sorted(r["weeks"]) for r in
                spark.table(SILVER).filter(F.col("_first_batch_id").isin(pending))
                .groupBy("_first_batch_id").agg(F.collect_set("week_no").alias("weeks")).collect()}
    weeks = sorted({w for ws in by_batch.values() for w in ws})
    if weeks:
        wk = ", ".join(str(w) for w in weeks)
        for table, q in [(GOLD_DAILY, Q_DAILY), (GOLD_PRODUCT, Q_PRODUCT), (GOLD_CATEGORY, Q_CATEGORY)]:
            spark.sql(f"INSERT INTO {table} REPLACE WHERE week_no IN ({wk}) "
                      + q.format(silver=SILVER, dim_product=DIM_PRODUCT, pred=f"s.week_no IN ({wk})"))
    elapsed = time.time() - t0
    upsert_many(GOLD_LEDGER, GLEDGER_DDL, [
        {"batch_id": b, "status": "COMPLETED", "weeks_recomputed": ",".join(map(str, by_batch.get(b, []))),
         "run_id": run_id, "started_at": started, "finished_at": datetime.now(), "run_seconds": elapsed}
        for b in pending])
    return pending

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Full-refresh baseline
# MAGIC Reads every delivery up to `k`, validates, de-duplicates on the line key, and rebuilds Silver, quarantine,
# MAGIC the household dimension and the three Gold tables from scratch (no ledger, no incremental logic).

# COMMAND ----------

def full_refresh(k):
    t0 = time.perf_counter()
    paths = [f"{LANDING}/batch_id={i:04d}" for i in range(1, k + 1)]
    prod_ids = spark.table(SRC_PRODUCT).select(F.col("product_id").alias("_p_id")).distinct()
    checked = validate(spark.read.option("header", True).schema(SCHEMA_DDL).csv(paths), prod_ids)
    is_valid = F.col("reject_reasons") == ""
    (derive(checked.filter(is_valid)).dropDuplicates(["line_key"]).select(*COMMON_COLS)
     .write.mode("overwrite").option("overwriteSchema", True).partitionBy("week_no").saveAsTable(FULL_SILVER))
    (checked.filter(~is_valid).select(*SRC_COLS, "reject_reasons")
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(FULL_QUAR))
    t1 = time.perf_counter()
    build_dim_household(FULL_SILVER, FULL_DIM_HH)
    for table, q in [(FULL_DAILY, Q_DAILY), (FULL_PRODUCT, Q_PRODUCT), (FULL_CATEGORY, Q_CATEGORY)]:
        spark.sql(f"CREATE OR REPLACE TABLE {table} USING DELTA PARTITIONED BY (week_no) AS "
                  + q.format(silver=FULL_SILVER, dim_product=DIM_PRODUCT, pred="1=1"))
    t2 = time.perf_counter()
    return {"silver_s": t1 - t0, "gold_s": t2 - t1, "total_s": t2 - t0}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Benchmark harness

# COMMAND ----------

def quiet(fn, *a, **kw):
    with contextlib.redirect_stdout(io.StringIO()):
        return fn(*a, **kw)


def processed_deliveries():
    return spark.table(LEDGER).filter("status IN ('LOADED','SKIPPED_DUPLICATE_CONTENT')").count()


def advance(to_k):
    """Run the incremental pipeline one delivery per run until `to_k` deliveries are processed. Timed end to end."""
    for k in range(processed_deliveries() + 1, to_k + 1):
        t0 = time.perf_counter(); quiet(ingest_pending, 1)
        t1 = time.perf_counter(); quiet(process_pending, 1)
        t2 = time.perf_counter(); quiet(refresh_gold, 1)
        t3 = time.perf_counter()
        spark.createDataFrame([(k, t1 - t0, t2 - t1, t3 - t2, t3 - t0, datetime.now())], TIMING_DDL) \
            .write.mode("append").saveAsTable(INC_TIMING)
        print(f"delivery {k:>3}: bronze {t1 - t0:5.1f}s  silver {t2 - t1:5.1f}s  gold {t3 - t2:5.1f}s  total {t3 - t0:5.1f}s")


def digest(df):
    r = df.agg(F.count(F.lit(1)).alias("n"),
               F.sum(F.pmod(F.xxhash64(*df.columns), F.lit(2147483647))).alias("h")).first()
    return (r["n"], r["h"])


def exact_equal(a, b):
    return a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


def evaluate_checkpoint(k, repeats=REPEATS):
    if spark.table(CKPT).filter(f"k = {k}").count() > 0:
        print(f"checkpoint {k} already evaluated"); return
    assert processed_deliveries() == k, f"incremental pipeline is at {processed_deliveries()}, not {k}; run advance({k}) first"

    runs = [quiet(full_refresh, k) for _ in range(repeats)]        # last run leaves the full-refresh tables in place
    totals = [r["total_s"] for r in runs]

    cols_q = SRC_COLS + ["reject_reasons"]
    silver_equal = digest(spark.table(SILVER).select(*COMMON_COLS)) == digest(spark.table(FULL_SILVER).select(*COMMON_COLS))
    quar_equal = digest(spark.table(QUAR).select(*cols_q)) == digest(spark.table(FULL_QUAR).select(*cols_q))
    gold_pairs = [(GOLD_DAILY, FULL_DAILY), (GOLD_PRODUCT, FULL_PRODUCT), (GOLD_CATEGORY, FULL_CATEGORY)]
    gold_equal = all(digest(spark.table(a)) == digest(spark.table(b)) for a, b in gold_pairs)
    strong = None
    if k == max(CHECKPOINTS):
        strong = (exact_equal(spark.table(SILVER).select(*COMMON_COLS), spark.table(FULL_SILVER).select(*COMMON_COLS))
                  and exact_equal(spark.table(QUAR).select(*cols_q), spark.table(FULL_QUAR).select(*cols_q))
                  and all(exact_equal(spark.table(a), spark.table(b)) for a, b in gold_pairs))

    plan = spark.table(ts("qa_delivery_plan"))
    rows_inc = plan.filter(f"batch_seq = {k}").first()["delivered_rows"]
    rows_full = plan.filter(f"batch_seq <= {k}").agg(F.sum("delivered_rows")).first()[0]
    wk_row = spark.table(GOLD_LEDGER).filter(f"batch_id = '{k:04d}'").first()
    weeks = [int(w) for w in (wk_row["weeks_recomputed"] or "").split(",") if w] if wk_row else []
    gold_inc = spark.table(SILVER).filter(F.col("week_no").isin(weeks)).count() if weeks else 0
    silver_rows = spark.table(SILVER).count()

    timing = spark.table(INC_TIMING).filter(f"batch_seq <= {k}").orderBy(F.desc("batch_seq")).limit(5).collect()
    inc_k = spark.table(INC_TIMING).filter(f"batch_seq = {k}").first()["total_s"]
    rec = (k, statistics.median(totals), min(totals), max(totals),
           statistics.median([r["silver_s"] for r in runs]), statistics.median([r["gold_s"] for r in runs]),
           inc_k, statistics.median([t["total_s"] for t in timing]), int(rows_inc), int(rows_full), int(gold_inc),
           int(silver_rows), int(silver_rows), spark.table(QUAR).count(), silver_equal, quar_equal, gold_equal,
           strong, datetime.now())
    spark.createDataFrame([rec], CKPT_DDL).write.mode("append").saveAsTable(CKPT)
    print(f"checkpoint {k}: full refresh median {statistics.median(totals):.1f}s (min {min(totals):.1f}, max {max(totals):.1f}) | "
          f"incremental delivery {inc_k:.1f}s | equal: silver={silver_equal} quarantine={quar_equal} gold={gold_equal} strong={strong}")


def run_checkpoint(k):
    advance(k)
    evaluate_checkpoint(k)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Run the checkpoints, one cell at a time
# MAGIC Each cell is safe to rerun. If a cell is interrupted, run it again and it continues where it stopped.
# MAGIC Expect roughly 25 seconds per delivery for the incremental side plus the full-refresh repeats.

# COMMAND ----------

run_checkpoint(1)

# COMMAND ----------

run_checkpoint(5)

# COMMAND ----------

run_checkpoint(10)

# COMMAND ----------

run_checkpoint(20)

# COMMAND ----------

run_checkpoint(40)

# COMMAND ----------

run_checkpoint(60)

# COMMAND ----------

run_checkpoint(80)

# COMMAND ----------

run_checkpoint(103)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Results

# COMMAND ----------

ck = spark.table(CKPT).orderBy("k")
display(ck.select("k", F.round("inc_batch_s", 1).alias("incremental_s"), F.round("inc_last5_median_s", 1).alias("incremental_last5_median_s"),
                  F.round("full_median_s", 1).alias("full_median_s"), F.round("full_min_s", 1).alias("full_min_s"),
                  F.round("full_max_s", 1).alias("full_max_s"),
                  F.round(F.col("full_median_s") / F.col("inc_batch_s"), 2).alias("full_over_incremental"),
                  "rows_landing_inc", "rows_landing_full", "gold_rows_inc", "gold_rows_full",
                  "silver_equal", "quarantine_equal", "gold_equal", "strong_check"))

# COMMAND ----------

# Cost of keeping the system current after EVERY delivery.
# Incremental: measured. Full refresh: interpolated between the measured checkpoints (an estimate).
import numpy as np
c = ck.toPandas()
inc = spark.table(INC_TIMING).orderBy("batch_seq").toPandas()
full_est = np.interp(inc["batch_seq"], c["k"], c["full_median_s"])
print(f"deliveries measured: {len(inc)}")
print(f"incremental, total seconds over all deliveries : {inc['total_s'].sum():8.0f}")
print(f"full refresh after each delivery (estimated)   : {full_est.sum():8.0f}")
print(f"estimated ratio (full / incremental)           : {full_est.sum() / inc['total_s'].sum():8.2f}")
cross = c[c["full_median_s"] > c["inc_batch_s"]]
print("first checkpoint where one full refresh takes longer than one incremental run:",
      int(cross["k"].min()) if len(cross) else "none within the measured range")

# COMMAND ----------

# Incremental time per delivery split by layer (chart: x = batch_seq, stacked bars of bronze_s, silver_s, gold_s)
display(spark.table(INC_TIMING).orderBy("batch_seq"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste back: the printed line of every checkpoint, the results table, and the four summary lines.

# COMMAND ----------

# MAGIC %md
# MAGIC delivery   2: bronze   5.3s  silver   9.0s  gold   9.6s  total  24.0s
# MAGIC delivery   3: bronze   6.8s  silver   8.8s  gold   9.9s  total  25.5s
# MAGIC delivery   4: bronze   6.1s  silver   8.6s  gold   9.5s  total  24.2s
# MAGIC delivery   5: bronze   5.4s  silver   9.7s  gold   9.6s  total  24.8s
# MAGIC checkpoint 5: full refresh median 12.7s (min 12.4, max 13.2) | incremental delivery 24.8s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC delivery   6: bronze   5.2s  silver   8.7s  gold  10.9s  total  24.7s
# MAGIC delivery   7: bronze   5.2s  silver   8.5s  gold   9.1s  total  22.8s
# MAGIC delivery   8: bronze   5.5s  silver   8.5s  gold   9.2s  total  23.2s
# MAGIC delivery   9: bronze   5.9s  silver   9.0s  gold   8.6s  total  23.5s
# MAGIC delivery  10: bronze   5.3s  silver   9.4s  gold   9.4s  total  24.1s
# MAGIC checkpoint 10: full refresh median 14.8s (min 13.7, max 15.1) | incremental delivery 24.1s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC delivery  11: bronze   5.6s  silver   8.9s  gold   9.8s  total  24.3s
# MAGIC delivery  12: bronze   5.4s  silver   8.4s  gold   9.3s  total  23.0s
# MAGIC delivery  13: bronze   6.2s  silver   8.9s  gold   8.8s  total  23.9s
# MAGIC delivery  14: bronze   5.9s  silver   9.3s  gold   9.1s  total  24.3s
# MAGIC delivery  15: bronze   5.3s  silver   9.2s  gold  10.2s  total  24.7s
# MAGIC delivery  16: bronze   5.5s  silver   8.7s  gold   9.0s  total  23.2s
# MAGIC delivery  17: bronze   5.1s  silver   8.5s  gold   9.0s  total  22.6s
# MAGIC delivery  18: bronze   5.4s  silver   9.1s  gold   9.4s  total  23.9s
# MAGIC delivery  19: bronze   5.5s  silver   8.6s  gold   8.7s  total  22.9s
# MAGIC delivery  20: bronze   5.2s  silver   9.0s  gold   9.0s  total  23.2s
# MAGIC checkpoint 20: full refresh median 16.5s (min 16.4, max 18.8) | incremental delivery 23.2s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC
# MAGIC delivery  21: bronze   5.5s  silver  10.3s  gold  10.0s  total  25.8s
# MAGIC delivery  22: bronze   5.2s  silver   8.6s  gold   9.2s  total  23.0s
# MAGIC delivery  23: bronze   5.5s  silver   8.7s  gold   9.2s  total  23.4s
# MAGIC delivery  24: bronze   5.5s  silver   8.7s  gold   9.0s  total  23.2s
# MAGIC delivery  25: bronze   5.3s  silver   8.8s  gold   8.7s  total  22.9s
# MAGIC delivery  26: bronze   5.3s  silver   8.6s  gold   9.1s  total  23.1s
# MAGIC delivery  27: bronze   5.3s  silver   8.2s  gold  10.3s  total  23.9s
# MAGIC delivery  28: bronze   5.4s  silver   8.5s  gold   8.9s  total  22.8s
# MAGIC delivery  29: bronze   5.4s  silver   9.5s  gold  10.7s  total  25.6s
# MAGIC delivery  30: bronze   5.6s  silver   9.2s  gold   9.4s  total  24.1s
# MAGIC delivery  31: bronze   5.9s  silver   8.7s  gold   8.5s  total  23.1s
# MAGIC delivery  32: bronze   5.2s  silver   9.2s  gold   9.4s  total  23.8s
# MAGIC delivery  33: bronze   5.6s  silver   8.7s  gold   9.0s  total  23.3s
# MAGIC delivery  34: bronze   5.9s  silver   8.9s  gold   9.4s  total  24.2s
# MAGIC delivery  35: bronze   5.1s  silver   8.4s  gold   8.8s  total  22.2s
# MAGIC delivery  36: bronze   5.3s  silver   9.1s  gold   8.9s  total  23.3s
# MAGIC delivery  37: bronze   5.9s  silver   9.4s  gold  10.2s  total  25.5s
# MAGIC delivery  38: bronze   5.3s  silver   8.9s  gold  10.1s  total  24.3s
# MAGIC delivery  39: bronze   5.0s  silver   8.8s  gold   9.7s  total  23.5s
# MAGIC delivery  40: bronze   5.4s  silver   8.9s  gold   8.8s  total  23.1s
# MAGIC checkpoint 40: full refresh median 17.5s (min 17.2, max 18.5) | incremental delivery 23.1s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC
# MAGIC delivery  41: bronze   6.3s  silver   8.6s  gold   9.6s  total  24.4s
# MAGIC delivery  42: bronze   5.1s  silver   8.2s  gold   9.2s  total  22.5s
# MAGIC delivery  43: bronze   5.3s  silver   9.8s  gold   8.3s  total  23.4s
# MAGIC delivery  44: bronze   5.0s  silver   9.5s  gold   8.9s  total  23.3s
# MAGIC delivery  45: bronze   5.3s  silver   8.9s  gold   9.4s  total  23.5s
# MAGIC delivery  46: bronze   5.2s  silver   8.2s  gold   8.7s  total  22.2s
# MAGIC delivery  47: bronze   5.1s  silver   8.2s  gold   9.2s  total  22.4s
# MAGIC delivery  48: bronze   5.5s  silver   9.4s  gold   8.3s  total  23.2s
# MAGIC delivery  49: bronze   6.0s  silver   8.7s  gold   9.0s  total  23.6s
# MAGIC delivery  50: bronze   5.5s  silver   8.5s  gold  10.9s  total  24.9s
# MAGIC delivery  51: bronze   5.1s  silver   9.6s  gold   9.8s  total  24.6s
# MAGIC delivery  52: bronze   5.5s  silver   9.2s  gold  10.0s  total  24.7s
# MAGIC delivery  53: bronze   6.1s  silver   9.1s  gold   8.4s  total  23.7s
# MAGIC delivery  54: bronze   5.5s  silver   8.8s  gold   8.4s  total  22.7s
# MAGIC delivery  55: bronze   5.3s  silver   9.7s  gold   8.8s  total  23.8s
# MAGIC delivery  56: bronze   5.1s  silver   8.6s  gold   8.6s  total  22.3s
# MAGIC delivery  57: bronze   5.0s  silver   8.7s  gold   9.2s  total  22.9s
# MAGIC delivery  58: bronze   5.8s  silver   8.8s  gold   8.6s  total  23.2s
# MAGIC delivery  59: bronze   5.3s  silver   9.4s  gold   8.8s  total  23.5s
# MAGIC delivery  60: bronze   5.4s  silver   9.9s  gold   9.1s  total  24.3s
# MAGIC checkpoint 60: full refresh median 21.9s (min 21.1, max 22.9) | incremental delivery 24.3s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC
# MAGIC delivery  61: bronze   5.5s  silver   9.1s  gold   9.8s  total  24.4s
# MAGIC delivery  62: bronze   6.1s  silver   8.7s  gold   9.0s  total  23.7s
# MAGIC delivery  63: bronze   5.2s  silver   9.1s  gold   8.4s  total  22.7s
# MAGIC delivery  64: bronze   5.0s  silver   8.6s  gold   8.5s  total  22.1s
# MAGIC delivery  65: bronze   5.0s  silver   9.3s  gold   8.9s  total  23.3s
# MAGIC delivery  66: bronze   5.1s  silver   8.7s  gold   8.4s  total  22.2s
# MAGIC delivery  67: bronze   5.7s  silver   8.8s  gold   8.8s  total  23.2s
# MAGIC delivery  68: bronze   6.2s  silver   8.8s  gold   8.5s  total  23.4s
# MAGIC delivery  69: bronze   5.1s  silver  10.0s  gold   8.7s  total  23.8s
# MAGIC delivery  70: bronze   5.0s  silver   9.5s  gold   9.1s  total  23.7s
# MAGIC delivery  71: bronze   5.3s  silver   8.8s  gold   8.7s  total  22.9s
# MAGIC delivery  72: bronze   5.0s  silver   9.0s  gold   9.4s  total  23.4s
# MAGIC delivery  73: bronze   5.6s  silver   9.2s  gold   8.7s  total  23.6s
# MAGIC delivery  74: bronze   6.2s  silver  10.1s  gold   9.3s  total  25.7s
# MAGIC delivery  75: bronze   5.3s  silver   9.6s  gold   8.9s  total  23.9s
# MAGIC delivery  76: bronze   4.9s  silver   9.1s  gold   9.3s  total  23.3s
# MAGIC delivery  77: bronze   5.0s  silver   9.2s  gold   9.8s  total  23.9s
# MAGIC delivery  78: bronze   5.2s  silver   8.8s  gold   8.8s  total  22.9s
# MAGIC delivery  79: bronze   5.7s  silver   8.6s  gold   9.0s  total  23.4s
# MAGIC delivery  80: bronze   5.6s  silver   8.9s  gold   8.4s  total  22.9s
# MAGIC checkpoint 80: full refresh median 23.6s (min 23.2, max 27.2) | incremental delivery 22.9s | equal: silver=True quarantine=True gold=True strong=None
# MAGIC
# MAGIC
# MAGIC delivery  81: bronze   5.3s  silver   8.6s  gold   9.6s  total  23.5s
# MAGIC delivery  82: bronze   5.1s  silver   8.9s  gold   9.5s  total  23.5s
# MAGIC delivery  83: bronze   5.7s  silver   8.8s  gold   8.9s  total  23.5s
# MAGIC delivery  84: bronze   5.6s  silver   9.2s  gold   9.1s  total  23.8s
# MAGIC delivery  85: bronze   5.3s  silver  10.8s  gold   8.7s  total  24.7s
# MAGIC delivery  86: bronze   5.1s  silver   8.8s  gold   9.2s  total  23.1s
# MAGIC delivery  87: bronze   5.5s  silver   9.1s  gold   8.6s  total  23.2s
# MAGIC delivery  88: bronze   5.1s  silver   8.6s  gold   8.6s  total  22.4s
# MAGIC delivery  89: bronze   5.1s  silver   8.6s  gold   9.0s  total  22.7s
# MAGIC delivery  90: bronze   5.1s  silver   8.6s  gold   8.6s  total  22.3s
# MAGIC delivery  91: bronze   5.3s  silver  10.7s  gold   9.1s  total  25.1s
# MAGIC delivery  92: bronze   5.3s  silver   8.5s  gold   9.7s  total  23.5s
# MAGIC delivery  93: bronze   5.1s  silver   8.9s  gold  10.2s  total  24.2s
# MAGIC delivery  94: bronze   5.2s  silver   9.3s  gold   9.0s  total  23.4s
# MAGIC delivery  95: bronze   5.5s  silver   9.5s  gold   9.6s  total  24.6s
# MAGIC delivery  96: bronze   5.1s  silver   8.6s  gold   8.3s  total  22.0s
# MAGIC delivery  97: bronze   5.3s  silver   8.7s  gold   9.5s  total  23.6s
# MAGIC delivery  98: bronze   5.2s  silver   9.0s  gold   8.9s  total  23.1s
# MAGIC delivery  99: bronze   5.0s  silver   8.6s  gold   9.0s  total  22.6s
# MAGIC delivery 100: bronze   5.2s  silver   9.6s  gold   8.9s  total  23.7s
# MAGIC delivery 101: bronze   4.9s  silver   8.5s  gold   8.1s  total  21.5s
# MAGIC delivery 102: bronze   5.2s  silver   8.5s  gold   9.6s  total  23.3s
# MAGIC delivery 103: bronze   3.9s  silver   1.5s  gold   0.7s  total   6.1s
# MAGIC checkpoint 103: full refresh median 26.5s (min 26.3, max 26.7) | incremental delivery 6.1s | equal: silver=True quarantine=False gold=True strong=False
# MAGIC
# MAGIC
# MAGIC Results Table:
# MAGIC k	incremental_s	incremental_last5_median_s	full_median_s	full_min_s	full_max_s	full_over_incremental	rows_landing_inc	rows_landing_full	gold_rows_inc	gold_rows_full	silver_equal	quarantine_equal	gold_equal	strong_check
# MAGIC 1	40.8	40.8	14.4	12.3	20	0.35	1895	1895	1867	1867	true	true	true	null
# MAGIC 5	24.8	24.8	12.7	12.4	13.2	0.51	7218	23040	7077	22628	true	true	true	null
# MAGIC 10	24.1	23.5	14.8	13.7	15.1	0.61	13639	75818	13345	74388	true	true	true	null
# MAGIC 20	23.2	23.2	16.5	16.4	18.8	0.71	30080	308618	29521	302587	true	true	true	null
# MAGIC 40	23.1	23.5	17.5	17.2	18.5	0.76	26751	850551	26235	833700	true	true	true	null
# MAGIC 60	24.3	23.2	21.9	21.1	22.9	0.9	28356	1421502	27702	1392975	true	true	true	null
# MAGIC 80	22.9	23.3	23.6	23.2	27.2	1.03	26706	1983556	26160	1942772	true	true	true	null
# MAGIC 103	6.1	22.6	26.5	26.3	26.7	4.37	30080	2645809	0	2561690	true	false	true	false
# MAGIC
# MAGIC
# MAGIC The Four Summary lines:
# MAGIC deliveries measured: 103
# MAGIC incremental, total seconds over all deliveries :     2424
# MAGIC full refresh after each delivery (estimated)   :     2064
# MAGIC estimated ratio (full / incremental)           :     0.85
# MAGIC first checkpoint where one full refresh takes longer than one incremental run: 80 

# COMMAND ----------


