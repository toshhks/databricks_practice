# Databricks notebook source
# MAGIC %md
# MAGIC # 04. Silver cleansing
# MAGIC
# MAGIC Reads bronze tables, applies the task filters, and writes
# MAGIC `silver.taxi`, `silver.drivers`, and `silver.users`.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "lakehouse"
BRONZE_TAXI_TABLE = f"{CATALOG}.bronze.taxi"
BRONZE_USERS_TABLE = f"{CATALOG}.bronze.users"
BRONZE_DRIVERS_TABLE = f"{CATALOG}.bronze.drivers"
SILVER_TAXI_TABLE = f"{CATALOG}.silver.taxi"
SILVER_USERS_TABLE = f"{CATALOG}.silver.users"
SILVER_DRIVERS_TABLE = f"{CATALOG}.silver.drivers"

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA silver")

bronze_taxi = spark.table(BRONZE_TAXI_TABLE)
bronze_users = spark.table(BRONZE_USERS_TABLE)
bronze_drivers = spark.table(BRONZE_DRIVERS_TABLE)

bronze_taxi_count = bronze_taxi.count()
bronze_users_count = bronze_users.count()
bronze_drivers_count = bronze_drivers.count()

print(f"{BRONZE_TAXI_TABLE}: {bronze_taxi_count}")
print(f"{BRONZE_USERS_TABLE}: {bronze_users_count}")
print(f"{BRONZE_DRIVERS_TABLE}: {bronze_drivers_count}")

# COMMAND ----------

silver_taxi = (
    bronze_taxi.filter(
        (F.col("passenger_count") > 0)
        & (F.col("trip_distance") > 0)
        & (F.col("fare_amount") > 0)
    )
    .withColumn(
        "description",
        F.when(F.col("payment_type") == 1, F.lit("Credit Card"))
        .when(F.col("payment_type") == 2, F.lit("Cash"))
        .otherwise(F.lit("Other")),
    )
    .withColumn("ingest_time", F.current_timestamp())
    .dropDuplicates()
)

silver_drivers = (
    bronze_drivers.filter(
        (F.col("experience") > 0) & (F.col("rating").between(1.0, 5.0))
    )
    .withColumn("ingest_time", F.current_timestamp())
    .dropDuplicates(["driver_id"])
)

# The assignment Avro file has no registration timestamp.
# registration_date is therefore the silver load date.
silver_users = (
    bronze_users.filter(F.col("name").isNotNull())
    .withColumn("ingest_time", F.current_timestamp())
    .withColumn("registration_date", F.to_date(F.col("ingest_time")))
    .dropDuplicates()
)

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {SILVER_TAXI_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {SILVER_DRIVERS_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {SILVER_USERS_TABLE}")

(
    silver_taxi.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_TAXI_TABLE)
)
(
    silver_drivers.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_DRIVERS_TABLE)
)
(
    silver_users.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_USERS_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

silver_taxi_df = spark.table(SILVER_TAXI_TABLE)
silver_drivers_df = spark.table(SILVER_DRIVERS_TABLE)
silver_users_df = spark.table(SILVER_USERS_TABLE)

display(spark.sql(f"SHOW TABLES IN {CATALOG}.silver"))
display(silver_taxi_df.limit(10))
display(silver_drivers_df.limit(10))
display(silver_users_df.limit(10))

# COMMAND ----------

silver_taxi_count = silver_taxi_df.count()
silver_drivers_count = silver_drivers_df.count()
silver_users_count = silver_users_df.count()

if silver_taxi_df.filter(
    (F.col("passenger_count") <= 0)
    | (F.col("trip_distance") <= 0)
    | (F.col("fare_amount") <= 0)
    | F.col("passenger_count").isNull()
    | F.col("trip_distance").isNull()
    | F.col("fare_amount").isNull()
).count():
    raise RuntimeError("silver.taxi still contains invalid trips")

invalid_description = silver_taxi_df.filter(
    ((F.col("payment_type") == 1) & (F.col("description") != "Credit Card"))
    | ((F.col("payment_type") == 2) & (F.col("description") != "Cash"))
    | (
        (~F.col("payment_type").isin(1, 2) | F.col("payment_type").isNull())
        & (F.col("description") != "Other")
    )
).count()
if invalid_description:
    raise RuntimeError("silver.taxi description mapping does not match payment_type")

if bronze_drivers_count == 0:
    raise RuntimeError("bronze.drivers is empty; rerun notebooks/03_streaming_drivers.py")
if silver_drivers_count == 0:
    raise RuntimeError("silver.drivers is empty after cleansing")

if silver_drivers_df.filter(
    (F.col("experience") <= 0) | (~F.col("rating").between(1.0, 5.0))
).count():
    raise RuntimeError("silver.drivers still contains invalid drivers")

if silver_drivers_df.count() != silver_drivers_df.select("driver_id").distinct().count():
    raise RuntimeError("silver.drivers still contains duplicate driver_id values")

if silver_users_df.filter(F.col("name").isNull()).count():
    raise RuntimeError("silver.users still contains null names")

if "description" not in silver_taxi_df.columns or "ingest_time" not in silver_taxi_df.columns:
    raise RuntimeError("silver.taxi is missing description or ingest_time")
if "ingest_time" not in silver_drivers_df.columns:
    raise RuntimeError("silver.drivers is missing ingest_time")
if "ingest_time" not in silver_users_df.columns or "registration_date" not in silver_users_df.columns:
    raise RuntimeError("silver.users is missing ingest_time or registration_date")

print(f"taxi bronze={bronze_taxi_count} silver={silver_taxi_count}")
print(f"drivers bronze={bronze_drivers_count} silver={silver_drivers_count}")
print(f"users bronze={bronze_users_count} silver={silver_users_count}")
print("Silver cleansing complete.")
