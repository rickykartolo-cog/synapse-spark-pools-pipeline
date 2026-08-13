# folder: bronze
# %%
%%configure
{
    "driverMemory": "28g",
    "driverCores": 4,
    "executorMemory": "28g",
    "executorCores": 4,
    "numExecutors": 4,
    "conf": {
        "spark.sql.shuffle.partitions": "32",
        "spark.microsoft.delta.optimizeWrite.enabled": "true",
        "spark.sql.session.timeZone": "UTC"
    }
}

# %% tags=["parameters"]
run_id = "manual"
env = "dev"
storage_account = "adlsdev01"
start_date = "2026-08-01"
end_date = "2026-08-01"
base_date = "2026-08-01"
scale_tier = "s"
seed = 20260812
update_rate = "0.05"
null_rate = "0.03"
duplicate_rate = "0.005"
orphan_fk_rate = "0.002"
out_of_range_rate = "0.001"

# %%
# -------------------------------------------------------------------------
# nb_gen_fact_orders
# Generate mock raw order JSON files in bronze/erp/orders/_raw/.
# Supports both seed (date range) and daily incremental (single date).
# Idempotency: each ingest_date partition is overwritten.
# -------------------------------------------------------------------------
import json
import math
import datetime as dt
from pyspark.sql import functions as F, types as T
from notebookutils import mssparkutils

ctx = dict(mssparkutils.runtime.context)
RUN_ID = run_id if run_id != "manual" else (ctx.get("pipelinejobid") or f"local-{dt.datetime.utcnow():%Y%m%d%H%M%S}")
NOTEBOOK = ctx.get("notebookname", "nb_gen_fact_orders")
POOL = mssparkutils.env.getPoolName()
LAKE = f"abfss://lake@{storage_account}.dfs.core.windows.net"
TARGET_PATH = f"{LAKE}/bronze/erp/orders/_raw"

SEED = int(seed)
START = dt.date.fromisoformat(start_date)
END   = dt.date.fromisoformat(end_date)
BASE  = dt.date.fromisoformat(base_date)
UPDATE_RATE = float(update_rate)
NULL_RATE = float(null_rate)
DUPLICATE_RATE = float(duplicate_rate)
ORPHAN_FK_RATE = float(orphan_fk_rate)
OUT_OF_RANGE_RATE = float(out_of_range_rate)

TIER_ORDERS = {"xs": 10_000, "s": 1_000_000, "m": 50_000_000, "l": 1_000_000_000}
TIER_CUSTOMERS = {"xs": 1_000, "s": 10_000, "m": 100_000, "l": 1_000_000}
TIER_PRODUCTS = {"xs": 100, "s": 1_000, "m": 10_000, "l": 100_000}
TIER_STORES = {"xs": 10, "s": 100, "m": 1_000, "l": 10_000}
N_ORDERS = TIER_ORDERS.get(scale_tier, 1_000_000)
N_CUSTOMERS = TIER_CUSTOMERS.get(scale_tier, 10_000)
N_PRODUCTS = TIER_PRODUCTS.get(scale_tier, 1_000)
N_STORES = TIER_STORES.get(scale_tier, 100)

# Number of days in the generation window
DATE_RANGE = [(START + dt.timedelta(days=i)) for i in range((END - START).days + 1)]
N_DAYS = len(DATE_RANGE)

# Per-day ceiling so order_id spaces do not overlap.
MAX_DAY_ORDERS = max(1, math.ceil(N_ORDERS / max(1, N_DAYS)) * 2)

# Key spaces (§5.5)
CUSTOMER_BASE = 100_000_000
PRODUCT_BASE  = 200_000_000
STORE_BASE    = 400_000_000
ORDER_BASE    = 300_000_000

STATUS_WEIGHTS = [("PLACED", 0.62), ("SHIPPED", 0.23), ("DELIVERED", 0.10), ("CANCELLED", 0.04), ("RETURNED", 0.01)]
UPDATE_STATUS_WEIGHTS = [("PLACED", 0.05), ("SHIPPED", 0.45), ("DELIVERED", 0.35), ("CANCELLED", 0.10), ("RETURNED", 0.05)]

def weighted_status_expr(u_col, weights):
    expr = F.lit(weights[-1][0])
    cum = 0.0
    for status, w in weights:
        cum += w
        expr = F.when(u_col < cum, F.lit(status)).otherwise(expr)
    return expr

started_at = dt.datetime.utcnow()

def build_orders_for_day(d: dt.date, day_index: int):
    """Return a DataFrame of raw order events for a single day.
    day_index is relative to BASE so daily incremental runs do not reuse id spaces."""
    day_seed = SEED + day_index
    day_offset = day_index * MAX_DAY_ORDERS
    n_day = max(1, N_ORDERS // N_DAYS)
    # Slight weekday skew: 20% more orders Tue-Fri
    dow = d.weekday()
    if dow in (1, 2, 3, 4):
        n_day = int(n_day * 1.2)

    n_updates = int(n_day * UPDATE_RATE)
    n_inserts = n_day - n_updates

    partitions = max(1, min(200, math.ceil(n_day / 50_000)))

    # ---------- new inserts ----------
    inserts = (
        spark.range(0, n_inserts, step=1, numPartitions=partitions)
             .withColumnRenamed("id", "seq")
             .withColumn("order_id", F.col("seq") + F.lit(ORDER_BASE + day_offset))
             .withColumn("event_type", F.lit("I"))
    )

    # ---------- updates of prior orders ----------
    prior_range_size = ORDER_BASE + day_offset - ORDER_BASE
    if n_updates > 0 and prior_range_size > 0:
        updates = (
            spark.range(0, n_updates, step=1, numPartitions=max(1, partitions // 4))
                 .withColumnRenamed("id", "seq")
                 .withColumn("order_id",
                             F.lit(ORDER_BASE) + F.pmod(
                                 F.xxhash64(F.col("seq"), F.lit(day_seed + 999)),
                                 F.lit(prior_range_size)).cast("bigint"))
                 .withColumn("event_type", F.lit("U"))
        )
    else:
        empty_schema = T.StructType([
            T.StructField("order_id", T.LongType(), True),
            T.StructField("event_type", T.StringType(), True),
            T.StructField("seq", T.LongType(), True)
        ])
        updates = spark.createDataFrame([], empty_schema)

    # Union inserts + updates
    events = inserts.select("order_id", "event_type")
    if n_updates > 0 and prior_range_size > 0:
        events = events.unionByName(updates.select("order_id", "event_type"))

    # ---------- derive dimensions and measures from order_id ----------
    # customer: Zipf-ish skew
    events = (
        events
        .withColumn("u_cust",
                    F.pmod(F.xxhash64(F.col("order_id"), F.lit(SEED + 11)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("cust_idx", F.floor(F.pow(F.col("u_cust"), F.lit(2.2)) * F.lit(N_CUSTOMERS)).cast("bigint"))
        .withColumn("customer_id", F.col("cust_idx") + F.lit(CUSTOMER_BASE))
        .withColumn("product_idx", F.pmod(F.xxhash64(F.col("order_id"), F.lit(SEED + 12)), F.lit(N_PRODUCTS)).cast("bigint"))
        .withColumn("product_id", F.col("product_idx") + F.lit(PRODUCT_BASE))
        .withColumn("store_idx",   F.pmod(F.xxhash64(F.col("order_id"), F.lit(SEED + 13)), F.lit(N_STORES)).cast("bigint"))
        .withColumn("store_id",    F.col("store_idx") + F.lit(STORE_BASE))
    )

    # ---------- timestamp inside business hours ----------
    events = (
        events
        .withColumn("h", F.xxhash64(F.col("order_id"), F.lit(day_seed + 20)))
        .withColumn("hour",   F.lit(8) + F.pmod(F.col("h"), F.lit(10)).cast("int"))
        .withColumn("minute", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 21)), F.lit(60)).cast("int"))
        .withColumn("second", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 22)), F.lit(60)).cast("int"))
        .withColumn("order_ts",
                    F.to_timestamp(
                        F.concat(F.lit(str(d)), F.lit(" "),
                                 F.lpad(F.col("hour").cast("string"), 2, "0"), F.lit(":"),
                                 F.lpad(F.col("minute").cast("string"), 2, "0"), F.lit(":"),
                                 F.lpad(F.col("second").cast("string"), 2, "0")),
                        "yyyy-MM-dd HH:mm:ss"))
        .drop("h", "hour", "minute", "second")
    )

    # ---------- quantity / unit_price / discount / order_amount ----------
    events = (
        events
        .withColumn("u_qty", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 30)), F.lit(100)) / F.lit(100.0))
        .withColumn("quantity",
                    F.when(F.col("u_qty") < 0.70, F.lit(1) + F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 31)), F.lit(4)).cast("int"))
                     .when(F.col("u_qty") < 0.95, F.lit(5) + F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 32)), F.lit(20)).cast("int"))
                     .otherwise(F.lit(25) + F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 33)), F.lit(100)).cast("int")))
        .withColumn("base_price",
                    F.round(F.lit(9.99) + F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 34)), F.lit(9_900)) / F.lit(100.0), 2))
        .withColumn("discount_pct",
                    F.round(F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 35)), F.lit(100)) / F.lit(100.0) * F.lit(0.25), 4))
        .withColumn("unit_price", F.col("base_price").cast("string"))
        .withColumn("order_amount",
                    F.round(F.col("quantity") * F.col("base_price") * (F.lit(1.0) - F.col("discount_pct")), 2)
                    .cast("string"))
        .withColumn("quantity", F.col("quantity").cast("string"))
        .withColumn("discount_pct", F.col("discount_pct").cast("string"))
        .drop("u_qty", "base_price", "cust_idx", "product_idx", "store_idx")
    )

    # ---------- status ----------
    events = (
        events
        .withColumn("u_status",
                    F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 40)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("status",
                    F.when(F.col("event_type") == "U",
                           weighted_status_expr(F.col("u_status"), UPDATE_STATUS_WEIGHTS))
                     .otherwise(weighted_status_expr(F.col("u_status"), STATUS_WEIGHTS)))
        .drop("u_status")
    )

    # ---------- inject realistic defects (bronze only) ----------
    # 1. nulls in optional columns (unit_price, discount_pct)
    events = (
        events
        .withColumn("u_null", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 50)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("unit_price",   F.when(F.col("u_null") < NULL_RATE, F.lit(None)).otherwise(F.col("unit_price")))
        .withColumn("discount_pct", F.when(F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 51)), F.lit(1_000_000)) / F.lit(1_000_000.0) < NULL_RATE,
                                           F.lit(None)).otherwise(F.col("discount_pct")))
        .drop("u_null")
    )

    # 2. orphan foreign keys (customer/product/store id outside valid ranges)
    events = (
        events
        .withColumn("u_orphan", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 52)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("customer_id", F.when(F.col("u_orphan") < ORPHAN_FK_RATE,
                                          F.col("customer_id") + F.lit(900_000_000))
                                   .otherwise(F.col("customer_id")))
        .drop("u_orphan")
    )

    # 3. out-of-range order_amount (negative or zero)
    events = (
        events
        .withColumn("u_oor", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 53)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("order_amount", F.when(F.col("u_oor") < OUT_OF_RANGE_RATE, F.lit("-9.99")).otherwise(F.col("order_amount")))
        .drop("u_oor")
    )

    # 4. malformed whitespace in status
    events = (
        events
        .withColumn("u_ws", F.pmod(F.xxhash64(F.col("order_id"), F.lit(day_seed + 54)), F.lit(1_000_000)) / F.lit(1_000_000.0))
        .withColumn("status", F.when(F.col("u_ws") < 0.01,
                                     F.concat(F.lit("  "), F.col("status"), F.lit("  ")))
                               .otherwise(F.col("status")))
        .drop("u_ws")
    )

    # Cast all values to strings to simulate raw JSON landing
    raw = (
        events
        .withColumn("order_id",     F.col("order_id").cast("string"))
        .withColumn("customer_id",  F.col("customer_id").cast("string"))
        .withColumn("product_id",   F.col("product_id").cast("string"))
        .withColumn("store_id",     F.col("store_id").cast("string"))
        .withColumn("order_ts",     F.col("order_ts").cast("string"))
        .withColumn("quantity",     F.col("quantity"))
        .withColumn("unit_price",   F.col("unit_price"))
        .withColumn("discount_pct", F.col("discount_pct"))
        .withColumn("order_amount", F.col("order_amount"))
        .withColumn("status",       F.col("status"))
        .select("order_id", "customer_id", "product_id", "store_id", "order_ts",
                "quantity", "unit_price", "discount_pct", "order_amount", "status")
    )

    # 5. duplicate rows (sample a fraction and union)
    if DUPLICATE_RATE > 0:
        dup_sample = raw.sample(False, DUPLICATE_RATE, seed=day_seed + 60)
        raw = raw.unionByName(dup_sample)

    return raw

# -------------------------------------------------------------------------
# Generate and write each day partition (driver loop over DAYS only).
# -------------------------------------------------------------------------
total_rows = 0
files_per_day = []

for d in DATE_RANGE:
    day_index = (d - BASE).days
    raw = build_orders_for_day(d, day_index)
    day_path = f"{TARGET_PATH}/ingest_date={d}"
    # Overwrite the raw partition for this day so reruns are idempotent.
    (raw.write.format("json")
       .mode("overwrite")
       .option("compression", "gzip")
       .save(day_path))
    day_count = raw.count()
    total_rows += day_count
    files_per_day.append((str(d), day_count))
    print(f"Wrote {day_count:,} raw order events for {d} to {day_path}")

# -------------------------------------------------------------------------
# Manifest stub for this generator run
# -------------------------------------------------------------------------
manifest = {
    "generator_version": "1.0.0",
    "generated_at_utc": dt.datetime.utcnow().isoformat() + "Z",
    "runtime": {"synapse_spark": "3.4", "spark": "3.4.1", "delta": "2.4.0", "python": "3.10"},
    "seed": SEED,
    "scale_tier": scale_tier,
    "n_orders": N_ORDERS,
    "date_range": [str(START), str(END)],
    "defect_rates": {
        "null_optional": NULL_RATE,
        "duplicate": DUPLICATE_RATE,
        "orphan_fk": ORPHAN_FK_RATE,
        "out_of_range": OUT_OF_RANGE_RATE,
        "update": UPDATE_RATE
    },
    "files_per_day": files_per_day
}

manifest_json = json.dumps(manifest, indent=2)
# Write manifest to control/manifest/<run_id>.json
mssparkutils.fs.put(f"{LAKE}/_control/manifest/{RUN_ID}_gen_fact_orders.json", manifest_json, overwrite=True)

# -------------------------------------------------------------------------
# Audit + exit
# -------------------------------------------------------------------------
ended_at = dt.datetime.utcnow()
(spark.createDataFrame(
    [(RUN_ID, ctx.get("pipelinejobid", ""), ctx.get("activityrunid", ""), NOTEBOOK, POOL,
      "bronze/erp/orders/_raw", None, 0, total_rows, 0, "SUCCEEDED", "", started_at, ended_at,
      (ended_at - started_at).total_seconds())],
    "run_id STRING, pipeline_job_id STRING, activity_run_id STRING, notebook_name STRING, pool_name STRING, "
    "target_table STRING, load_date DATE, rows_read BIGINT, rows_written BIGINT, rows_quarantined BIGINT, "
    "status STRING, error_message STRING, started_at TIMESTAMP, ended_at TIMESTAMP, duration_sec DOUBLE")
 .write.format("delta").mode("append").save(f"{LAKE}/_control/run_audit"))

mssparkutils.notebook.exit(json.dumps({
    "status": "SUCCEEDED",
    "run_id": RUN_ID,
    "notebook": NOTEBOOK,
    "target_path": TARGET_PATH,
    "total_rows": total_rows,
    "n_days": N_DAYS
}))
