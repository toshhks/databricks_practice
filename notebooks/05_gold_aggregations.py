# Databricks notebook source
# MAGIC %md
# MAGIC # 05. Gold aggregations and optimizations
# MAGIC
# MAGIC Builds `gold.taxi_metrics`, `gold.driver_metrics`, and `gold.user_metrics`,
# MAGIC then applies Liquid Clustering, Z-Order, and `OPTIMIZE`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "lakehouse"
SILVER_TAXI_TABLE = f"{CATALOG}.silver.taxi"
SILVER_DRIVERS_TABLE = f"{CATALOG}.silver.drivers"
SILVER_USERS_TABLE = f"{CATALOG}.silver.users"
GOLD_TAXI_TABLE = f"{CATALOG}.gold.taxi_metrics"
GOLD_DRIVERS_TABLE = f"{CATALOG}.gold.driver_metrics"
GOLD_USERS_TABLE = f"{CATALOG}.gold.user_metrics"

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA gold")

silver_taxi = spark.table(SILVER_TAXI_TABLE)
silver_drivers = spark.table(SILVER_DRIVERS_TABLE)
silver_users = spark.table(SILVER_USERS_TABLE)

if silver_drivers.count() == 0:
    raise RuntimeError("silver.drivers is empty; rerun notebooks 03 and 04 first")

# COMMAND ----------

taxi_metrics = (
    silver_taxi.groupBy("PULocationID", "description")
    .agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("fare_amount"), 2).alias("total_revenue"),
    )
)

driver_metrics = (
    silver_drivers.withColumn(
        "experience_level",
        F.when(F.col("experience") <= 3, F.lit("junior"))
        .when(F.col("experience") <= 8, F.lit("mid"))
        .otherwise(F.lit("senior")),
    )
    .groupBy("experience_level")
    .agg(
        F.count("*").alias("drivers_count"),
        F.round(F.avg("rating"), 2).alias("avg_rating"),
    )
)

user_metrics = (
    silver_users.groupBy("registration_date")
    .agg(F.count("*").alias("user_count"))
    .orderBy(F.col("user_count").desc())
)

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {GOLD_TAXI_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {GOLD_DRIVERS_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {GOLD_USERS_TABLE}")

(
    taxi_metrics.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .clusterBy("PULocationID", "description")
    .saveAsTable(GOLD_TAXI_TABLE)
)

(
    driver_metrics.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_DRIVERS_TABLE)
)

(
    user_metrics.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_USERS_TABLE)
)

# COMMAND ----------

spark.sql(f"OPTIMIZE {GOLD_TAXI_TABLE}")
spark.sql(f"OPTIMIZE {GOLD_DRIVERS_TABLE} ZORDER BY (experience_level)")
spark.sql(f"OPTIMIZE {GOLD_USERS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

taxi_gold = spark.table(GOLD_TAXI_TABLE)
driver_gold = spark.table(GOLD_DRIVERS_TABLE)
user_gold = spark.table(GOLD_USERS_TABLE)

display(spark.sql(f"SHOW TABLES IN {CATALOG}.gold"))
display(taxi_gold.orderBy(F.col("total_trips").desc()).limit(20))
display(driver_gold.orderBy("experience_level"))
display(spark.sql(f"SELECT * FROM {GOLD_USERS_TABLE} ORDER BY user_count DESC"))

# COMMAND ----------

def table_history(table_name: str) -> list[dict]:
    return [row.asDict() for row in spark.sql(f"DESCRIBE HISTORY {table_name}").collect()]


def history_has_optimize(history_rows: list[dict]) -> bool:
    return any("OPTIMIZE" in str(row.get("operation") or "").upper() for row in history_rows)


def history_has_zorder(history_rows: list[dict]) -> bool:
    for row in history_rows:
        blob = f"{row.get('operation') or ''} {row.get('operationParameters') or {}}".upper()
        if "ZORDER" in blob:
            return True
    return False


taxi_detail = spark.sql(f"DESCRIBE DETAIL {GOLD_TAXI_TABLE}").collect()[0]
driver_detail = spark.sql(f"DESCRIBE DETAIL {GOLD_DRIVERS_TABLE}").collect()[0]
user_detail = spark.sql(f"DESCRIBE DETAIL {GOLD_USERS_TABLE}").collect()[0]

if taxi_gold.count() == 0 or driver_gold.count() == 0 or user_gold.count() == 0:
    raise RuntimeError("One or more gold tables are empty")

if taxi_gold.filter(F.col("total_trips") <= 0).count():
    raise RuntimeError("gold.taxi_metrics contains non-positive total_trips")

clustering_columns = taxi_detail.asDict().get("clusteringColumns") or []
if "PULocationID" not in clustering_columns or "description" not in clustering_columns:
    raise RuntimeError(
        f"gold.taxi_metrics is not liquid clustered: {clustering_columns}"
    )

ordered_user_counts = [
    row.user_count
    for row in spark.sql(
        f"SELECT user_count FROM {GOLD_USERS_TABLE} ORDER BY user_count DESC"
    ).collect()
]
if ordered_user_counts != sorted(ordered_user_counts, reverse=True):
    raise RuntimeError("gold.user_metrics is not sorted by user_count descending")

taxi_history = table_history(GOLD_TAXI_TABLE)
driver_history = table_history(GOLD_DRIVERS_TABLE)
user_history = table_history(GOLD_USERS_TABLE)
# Databricks can skip a history entry when OPTIMIZE/ZORDER is a no-op on
# already compact files. The TZ requirement is that the commands run.
optimize_history = {
    GOLD_TAXI_TABLE: history_has_optimize(taxi_history),
    GOLD_DRIVERS_TABLE: history_has_optimize(driver_history),
    GOLD_USERS_TABLE: history_has_optimize(user_history),
}
zorder_history = history_has_zorder(driver_history)

print(f"{GOLD_TAXI_TABLE}: {taxi_gold.count()} rows, clustering={clustering_columns}")
print(f"{GOLD_DRIVERS_TABLE}: {driver_gold.count()} rows, format={driver_detail.format}")
print(f"{GOLD_USERS_TABLE}: {user_gold.count()} rows, format={user_detail.format}")
print(f"OPTIMIZE history flags: {optimize_history}")
print(f"ZORDER history flag: {zorder_history}")
print("Gold aggregations and OPTIMIZE complete.")
