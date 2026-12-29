# Databricks notebook source
# MAGIC %md
# MAGIC # 06. Enrich taxi trips with driver profiles
# MAGIC
# MAGIC Adds a synthetic `driver_id` to `silver.taxi` and writes
# MAGIC `gold.enriched_trips` with a LEFT JOIN to `silver.drivers`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "lakehouse"
SILVER_TAXI_TABLE = f"{CATALOG}.silver.taxi"
SILVER_DRIVERS_TABLE = f"{CATALOG}.silver.drivers"
GOLD_ENRICHED_TABLE = f"{CATALOG}.gold.enriched_trips"

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA gold")

silver_taxi = spark.table(SILVER_TAXI_TABLE)
silver_drivers = spark.table(SILVER_DRIVERS_TABLE)

silver_taxi_count = silver_taxi.count()
silver_drivers_count = silver_drivers.count()

if silver_taxi_count == 0:
    raise RuntimeError("silver.taxi is empty; rerun notebook 04 first")
if silver_drivers_count == 0:
    raise RuntimeError("silver.drivers is empty; rerun notebooks 03 and 04 first")

# COMMAND ----------

driver_ids = [
    row.driver_id
    for row in silver_drivers.select("driver_id").distinct().orderBy("driver_id").collect()
]
driver_count = len(driver_ids)
driver_id_array = F.array(*[F.lit(driver_id) for driver_id in driver_ids])

# The assignment Parquet file has no trip_id. Hash the trip attributes instead.
hash_columns = [column for column in silver_taxi.columns if column != "ingest_time"]
trip_hash = F.hash(*[F.col(column) for column in hash_columns])

taxi_with_driver = silver_taxi.withColumn(
    "driver_id",
    F.element_at(driver_id_array, F.pmod(trip_hash, F.lit(driver_count)) + F.lit(1)),
)

driver_profiles = silver_drivers.select(
    "driver_id",
    F.col("name").alias("driver_name"),
    "car_number",
    F.col("experience").alias("driver_experience"),
    F.col("rating").alias("driver_rating"),
    F.col("timestamp").alias("driver_timestamp"),
)

enriched_trips = taxi_with_driver.join(driver_profiles, on="driver_id", how="left")

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {GOLD_ENRICHED_TABLE}")

(
    enriched_trips.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_ENRICHED_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

enriched = spark.table(GOLD_ENRICHED_TABLE)
enriched_count = enriched.count()
matched_count = enriched.filter(F.col("driver_name").isNotNull()).count()

display(spark.sql(f"SHOW TABLES IN {CATALOG}.gold"))
display(enriched.limit(20))

# COMMAND ----------

if enriched_count != silver_taxi_count:
    raise RuntimeError(
        f"{GOLD_ENRICHED_TABLE} row count {enriched_count} != silver.taxi {silver_taxi_count}"
    )

if "driver_id" not in enriched.columns:
    raise RuntimeError(f"{GOLD_ENRICHED_TABLE} is missing driver_id")

if enriched.filter(F.col("driver_id").isNull()).count():
    raise RuntimeError(f"{GOLD_ENRICHED_TABLE} contains null driver_id values")

if matched_count == 0:
    raise RuntimeError("LEFT JOIN did not attach any driver profiles")

print(f"{SILVER_TAXI_TABLE}: {silver_taxi_count} rows")
print(f"{SILVER_DRIVERS_TABLE}: {silver_drivers_count} rows, unique driver_id={driver_count}")
print(f"{GOLD_ENRICHED_TABLE}: {enriched_count} rows, matched driver profiles={matched_count}")
print("Trip enrichment complete.")
