# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 5: Gold Layer - Dimensions, KPI Tables and Incremental Refresh
# MAGIC **Input:** `silver_transactions`, product and household snapshots
# MAGIC **Output:** three dimensions, three weekly-grain KPI tables, `ctl_gold_ledger`, and SQL visualizations
# MAGIC
# MAGIC Design:
# MAGIC - **Dimensions:** date, product, household (with an explicit `Unknown` value for households that have no demographics).
# MAGIC - **KPI tables are partitioned by `week_no`.** Each run finds the weeks that new Silver rows belong to
# MAGIC   (from `_first_batch_id`) and recomputes only those weeks with `INSERT ... REPLACE WHERE`.
# MAGIC - **Recompute is idempotent**, so a rerun, a late-arriving batch or a crash cannot double-count and needs no cleanup step.
# MAGIC - **Quantity is not a unit count in two departments** (fuel and miscellaneous transactions, found in Step 4),
# MAGIC   so `units_sold` excludes them. Revenue (`sales_value`) includes every valid line.

# COMMAND ----------

import uuid, time
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG, SCHEMA = "workspace", "dunnhumby"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

SILVER, SILVER_LEDGER = T("silver_transactions"), T("ctl_silver_ledger")
BRONZE_PRODUCT, BRONZE_HH = T("bronze_product"), T("bronze_hh_demographic")
DIM_DATE, DIM_PRODUCT, DIM_HH = T("gold_dim_date"), T("gold_dim_product"), T("gold_dim_household")
GOLD_DAILY, GOLD_PRODUCT, GOLD_CATEGORY = T("gold_daily_sales"), T("gold_product_sales_weekly"), T("gold_category_sales_weekly")
GOLD_LEDGER = T("ctl_gold_ledger")

# Departments where the quantity column does not hold an item count (Step 4 finding)
NON_UNIT_DEPARTMENTS = ["KIOSK-GAS", "MISC SALES TRAN"]
# Commodities that look like non-merchandise by name; they topped the product revenue ranking in the first run
NON_MERCHANDISE_COMMODITIES = ["COUPON/MISC ITEMS", "FUEL"]

SRC_COLS = ["household_key", "basket_id", "day", "product_id", "quantity", "sales_value", "store_id",
            "retail_disc", "trans_time", "week_no", "coupon_disc", "coupon_match_disc"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create KPI tables and ledger
# MAGIC `week_no` is the last column in every KPI table, so positional inserts line up whatever the engine does with partition columns.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_DAILY} (
  trans_date DATE, day INT, revenue DECIMAL(18,2), total_discount DECIMAL(18,2),
  line_items BIGINT, baskets BIGINT, active_households BIGINT, units_sold BIGINT,
  zero_sales_lines BIGINT, week_no INT
) USING DELTA PARTITIONED BY (week_no)""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_PRODUCT} (
  product_id INT, revenue DECIMAL(18,2), line_items BIGINT, baskets BIGINT, units_sold BIGINT, week_no INT
) USING DELTA PARTITIONED BY (week_no)""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {GOLD_CATEGORY} (
  department STRING, commodity_desc STRING, revenue DECIMAL(18,2), line_items BIGINT, baskets BIGINT,
  products_sold BIGINT, units_sold BIGINT, week_no INT
) USING DELTA PARTITIONED BY (week_no)""")

GLEDGER_DDL = ("batch_id STRING, status STRING, weeks_recomputed STRING, run_id STRING, "
               "started_at TIMESTAMP, finished_at TIMESTAMP, run_seconds DOUBLE")
spark.sql(f"CREATE TABLE IF NOT EXISTS {GOLD_LEDGER} ({GLEDGER_DDL}) USING DELTA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Dimensions
# MAGIC Product and date are static. The household dimension is rebuilt each run (about 2,500 rows) so new households are picked up.
# MAGIC These are Type 1 dimensions (current values, no history), which is sufficient for a static snapshot.

# COMMAND ----------

def build_dim_date():
    cal = spark.table(T("ref_day_calendar"))
    w = Window.partitionBy("week_no")
    (cal.withColumn("date_key", F.date_format("trans_date", "yyyyMMdd").cast("int"))
        .withColumn("week_first_date", F.min("trans_date").over(w))
        .withColumn("year", F.year("trans_date")).withColumn("month", F.month("trans_date"))
        .withColumn("day_of_week", F.dayofweek("trans_date"))          # 1 = Sunday
        .withColumn("day_name", F.date_format("trans_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("trans_date").isin(1, 7))
        .select("day", "date_key", "trans_date", "week_no", "week_first_date", "year", "month",
                "day_of_week", "day_name", "is_weekend")
        .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(DIM_DATE))


def build_dim_product():
    (spark.table(BRONZE_PRODUCT).drop("_source_file", "_ingested_at")
     .withColumn("quantity_is_unit_count",
                 ~F.coalesce(F.col("department").isin(NON_UNIT_DEPARTMENTS), F.lit(False)))
     .withColumn("is_merchandise",
                 ~(F.coalesce(F.col("department").isin(NON_UNIT_DEPARTMENTS), F.lit(False))
                   | F.coalesce(F.col("commodity_desc").isin(NON_MERCHANDISE_COMMODITIES), F.lit(False))))
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(DIM_PRODUCT))


def build_dim_household():
    hh = (spark.table(BRONZE_HH).drop("_source_file", "_ingested_at")
          .withColumn("has_demographics", F.lit(True)))
    dem_cols = [c for c in hh.columns if c not in ("household_key", "has_demographics")]
    (spark.table(SILVER).select("household_key").distinct()
     .join(hh, "household_key", "left")
     .fillna({"has_demographics": False}).fillna("Unknown", subset=dem_cols)
     .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(DIM_HH))


build_dim_date()
build_dim_product()
print("dim_date rows:", spark.table(DIM_DATE).count(), "| dim_product rows:", spark.table(DIM_PRODUCT).count())
display(spark.table(DIM_PRODUCT).groupBy("quantity_is_unit_count", "department").count()
        .filter("quantity_is_unit_count = false"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. KPI queries and the incremental refresh
# MAGIC Each query is limited to the affected weeks and written with `INSERT ... REPLACE WHERE`, which swaps exactly those partitions atomically.

# COMMAND ----------

Q_DAILY = """
SELECT s.trans_date, s.day,
       CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue,
       CAST(SUM(s.retail_disc + s.coupon_disc + s.coupon_match_disc) AS DECIMAL(18,2)) AS total_discount,
       COUNT(*) AS line_items,
       COUNT(DISTINCT s.basket_id) AS baskets,
       COUNT(DISTINCT s.household_key) AS active_households,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold,
       SUM(CASE WHEN s.dq_zero_sales THEN 1 ELSE 0 END) AS zero_sales_lines,
       s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE s.week_no IN ({wk})
GROUP BY s.trans_date, s.day, s.week_no
"""

Q_PRODUCT = """
SELECT s.product_id,
       CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue,
       COUNT(*) AS line_items,
       COUNT(DISTINCT s.basket_id) AS baskets,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold,
       s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE s.week_no IN ({wk})
GROUP BY s.product_id, s.week_no
"""

Q_CATEGORY = """
SELECT p.department, p.commodity_desc,
       CAST(SUM(s.sales_value) AS DECIMAL(18,2)) AS revenue,
       COUNT(*) AS line_items,
       COUNT(DISTINCT s.basket_id) AS baskets,
       COUNT(DISTINCT s.product_id) AS products_sold,
       SUM(CASE WHEN p.quantity_is_unit_count THEN s.quantity ELSE 0 END) AS units_sold,
       s.week_no
FROM {silver} s JOIN {dim_product} p ON s.product_id = p.product_id
WHERE s.week_no IN ({wk})
GROUP BY p.department, p.commodity_desc, s.week_no
"""

KPI_TABLES = [(GOLD_DAILY, Q_DAILY), (GOLD_PRODUCT, Q_PRODUCT), (GOLD_CATEGORY, Q_CATEGORY)]


def upsert_many(table, ddl, recs):
    fields = [f.split()[0] for f in ddl.split(", ")]
    spark.createDataFrame([tuple(r.get(k) for k in fields) for r in recs], ddl).createOrReplaceTempView("_upsert_src")
    spark.sql(f"""MERGE INTO {table} t USING _upsert_src s ON t.batch_id = s.batch_id
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")


def refresh_gold(max_batches=None):
    run_id, t0, started = uuid.uuid4().hex[:8], time.time(), datetime.now()
    silver_done = {r["batch_id"] for r in spark.table(SILVER_LEDGER).filter("status = 'COMPLETED'")
                   .select("batch_id").collect()}
    gold_done = {r["batch_id"] for r in spark.table(GOLD_LEDGER).filter("status = 'COMPLETED'")
                 .select("batch_id").collect()}
    pending = sorted(silver_done - gold_done)
    if max_batches:
        pending = pending[:max_batches]
    print(f"run {run_id}: {len(silver_done)} Silver batches, {len(gold_done)} already in Gold, "
          f"{len(pending)} to process now")
    if not pending:
        return []

    build_dim_household()

    by_batch = {r["_first_batch_id"]: sorted(r["weeks"]) for r in
                spark.table(SILVER).filter(F.col("_first_batch_id").isin(pending))
                .groupBy("_first_batch_id").agg(F.collect_set("week_no").alias("weeks")).collect()}
    weeks = sorted({w for ws in by_batch.values() for w in ws})

    if weeks:
        wk = ", ".join(str(w) for w in weeks)
        for table, q in KPI_TABLES:
            tm = time.time()
            spark.sql(f"INSERT INTO {table} REPLACE WHERE week_no IN ({wk}) "
                      + q.format(silver=SILVER, dim_product=DIM_PRODUCT, wk=wk))
            print(f"  recomputed {len(weeks)} week(s) in {table.split('.')[-1]}: {time.time() - tm:.1f}s")

    elapsed = time.time() - t0
    upsert_many(GOLD_LEDGER, GLEDGER_DDL, [
        {"batch_id": b, "status": "COMPLETED", "weeks_recomputed": ",".join(map(str, by_batch.get(b, []))),
         "run_id": run_id, "started_at": started, "finished_at": datetime.now(), "run_seconds": elapsed}
        for b in pending])
    print(f"run {run_id} finished: {len(pending)} batches, weeks {weeks[:3]}...{weeks[-3:]} "
          f"({len(weeks)} total), {elapsed:.1f}s wall-clock")
    return pending

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Incremental runs

# COMMAND ----------

refresh_gold(max_batches=30)       # run 1: Silver batches 0001-0030

# COMMAND ----------

refresh_gold()                     # run 2: the rest (includes the swapped weeks 50 and 51)

# COMMAND ----------

display(spark.table(GOLD_LEDGER).filter("batch_id IN ('0001','0050','0051','0102')").orderBy("batch_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verification
# MAGIC Part A reconciles Gold with Silver. Part B reconciles Gold with the **raw source file and the Step 2 fault manifest**,
# MAGIC independent of Bronze, Silver and the pipeline logic.

# COMMAND ----------

def check(name, actual, expected):
    print(f"{name:52s} actual={actual}  expected={expected}  {'OK' if actual == expected else 'MISMATCH'}")

S = spark.table(SILVER)
s_rev, s_cnt = S.agg(F.sum("sales_value"), F.count("*")).first()

d = spark.table(GOLD_DAILY).agg(F.sum("revenue"), F.sum("line_items"), F.sum("zero_sales_lines"), F.sum("units_sold")).first()
p = spark.table(GOLD_PRODUCT).agg(F.sum("revenue"), F.sum("line_items"), F.sum("units_sold")).first()
c = spark.table(GOLD_CATEGORY).agg(F.sum("revenue"), F.sum("line_items"), F.sum("units_sold")).first()

print("--- Part A: Gold vs Silver ---")
check("daily revenue = Silver revenue", d[0], s_rev)
check("daily line_items = Silver rows", d[1], s_cnt)
check("product-weekly revenue = daily revenue", p[0], d[0])
check("category-weekly revenue = daily revenue", c[0], d[0])
check("product/category line_items = daily", (p[1], c[1]), (d[1], d[1]))
check("units_sold equal across the three tables", (p[2], c[2]), (d[3], d[3]))
check("zero_sales_lines = Silver flag count", d[2], S.filter("dq_zero_sales").count())

# COMMAND ----------

print("--- Part B: Gold vs raw source (excluding natural invalid rows and injected faults) ---")
raw = spark.read.option("header", True).schema(
    "household_key INT, basket_id BIGINT, day INT, product_id INT, quantity INT, sales_value DECIMAL(10,2), "
    "store_id INT, retail_disc DECIMAL(10,2), trans_time INT, week_no INT, coupon_disc DECIMAL(10,2), "
    "coupon_match_disc DECIMAL(10,2)").csv(f"{RAW_PATH}/transaction_data.csv")

mut_keys = spark.table(T("qa_fault_manifest")).filter("fault_type NOT LIKE 'DUP%'").select("row_key")
expected_rows = (raw.withColumn("row_key", F.xxhash64(*SRC_COLS))
                 .filter("quantity > 0 AND sales_value >= 0 AND trans_time BETWEEN 0 AND 2359 AND trans_time % 100 < 60")
                 .join(F.broadcast(mut_keys), "row_key", "left_anti"))

e_rev, e_cnt = expected_rows.agg(F.sum("sales_value"), F.count("*")).first()
check("total revenue: Gold vs raw source", d[0], e_rev)
check("total line items: Gold vs raw source", d[1], e_cnt)

exp_w = expected_rows.groupBy("week_no").agg(F.sum("sales_value").alias("exp_rev"))
gold_w = spark.table(GOLD_DAILY).groupBy("week_no").agg(F.sum("revenue").alias("gold_rev"))
bad_weeks = exp_w.join(gold_w, "week_no", "full").filter("NOT (exp_rev <=> gold_rev)").count()
check("weeks whose revenue differs from raw source", bad_weeks, 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Idempotency and recompute tests

# COMMAND ----------

def gold_state():
    return (spark.table(GOLD_DAILY).count(), spark.table(GOLD_PRODUCT).count(), spark.table(GOLD_CATEGORY).count(),
            spark.table(GOLD_DAILY).agg(F.sum("revenue")).first()[0])

before = gold_state()
processed = refresh_gold()
print("batches processed:", len(processed), "| state unchanged:", before == gold_state())

# COMMAND ----------

# Force recomputation of weeks 50 and 51 (the swapped, late-arriving weeks) and confirm nothing is double-counted
before = gold_state()
spark.sql(f"DELETE FROM {GOLD_LEDGER} WHERE batch_id IN ('0050', '0051')")
processed = refresh_gold()
after = gold_state()
print("reprocessed:", processed, "| (daily, product, category rows, revenue) before:", before)
print("                                                              after: ", after, "| unchanged:", before == after)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. KPI visualizations
# MAGIC Run each query, then use **+ > Visualization** under the result to choose the chart. Suggested chart types are in the comments.
# MAGIC Week 1 covers only 5 days, so expect a lower first point.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Line chart: weekly revenue trend (x = week_no, y = weekly_revenue)
# MAGIC SELECT week_no, SUM(revenue) AS weekly_revenue, SUM(baskets) AS baskets
# MAGIC FROM workspace.dunnhumby.gold_daily_sales
# MAGIC GROUP BY week_no ORDER BY week_no

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bar chart: revenue by department (top 15)
# MAGIC SELECT department, SUM(revenue) AS revenue
# MAGIC FROM workspace.dunnhumby.gold_category_sales_weekly
# MAGIC GROUP BY department ORDER BY revenue DESC LIMIT 15

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bar chart: top 10 merchandise products by revenue (coupon/misc and fuel items excluded via is_merchandise)
# MAGIC SELECT p.product_id, p.brand, p.commodity_desc, SUM(g.revenue) AS revenue
# MAGIC FROM workspace.dunnhumby.gold_product_sales_weekly g
# MAGIC JOIN workspace.dunnhumby.gold_dim_product p ON g.product_id = p.product_id
# MAGIC WHERE p.is_merchandise
# MAGIC GROUP BY p.product_id, p.brand, p.commodity_desc ORDER BY revenue DESC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bar chart: average daily revenue by day of week
# MAGIC SELECT d.day_name, d.day_of_week, ROUND(AVG(g.revenue), 0) AS avg_daily_revenue
# MAGIC FROM workspace.dunnhumby.gold_daily_sales g
# MAGIC JOIN workspace.dunnhumby.gold_dim_date d ON g.day = d.day
# MAGIC GROUP BY d.day_name, d.day_of_week ORDER BY d.day_of_week

# COMMAND ----------

# MAGIC %md
# MAGIC ## Findings to record
# MAGIC Paste back: the two run summary lines, the ledger rows for 0001/0050/0051/0102, both verification parts,
# MAGIC the idempotency and recompute lines, and the four query results (or screenshots of the charts).
