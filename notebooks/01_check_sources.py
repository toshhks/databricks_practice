# Databricks notebook source
# MAGIC %md
# MAGIC # 01b. Check landing source files
# MAGIC
# MAGIC Verifies that `taxi_trips.parquet` and `users.avro` already exist in the landing
# MAGIC volume. This notebook does not generate or overwrite source files.

# COMMAND ----------

CATALOG = "lakehouse"
VOLUME_PATH = f"/Volumes/{CATALOG}/raw_files/landing"
TAXI_FILE_PATH = f"{VOLUME_PATH}/taxi_trips.parquet"
USERS_FILE_PATH = f"{VOLUME_PATH}/users.avro"

# COMMAND ----------

display(dbutils.fs.ls(VOLUME_PATH))

taxi = spark.read.parquet(TAXI_FILE_PATH)
users = spark.read.format("avro").load(USERS_FILE_PATH)

required_taxi_columns = {
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "payment_type",
    "PULocationID",
}
missing_taxi_columns = required_taxi_columns - set(taxi.columns)
if missing_taxi_columns:
    raise RuntimeError(f"taxi_trips.parquet is missing columns: {sorted(missing_taxi_columns)}")
if "name" not in users.columns:
    raise RuntimeError("users.avro is missing the name column")

taxi_count = taxi.count()
users_count = users.count()

print("Taxi schema:")
taxi.printSchema()
print("Users schema:")
users.printSchema()

# COMMAND ----------

volume_files = {item.name.rstrip("/") for item in dbutils.fs.ls(VOLUME_PATH)}
if "taxi_trips.parquet" not in volume_files:
    raise RuntimeError("taxi_trips.parquet is missing from the landing volume")
if "users.avro" not in volume_files:
    raise RuntimeError("users.avro is missing from the landing volume")
if taxi_count == 0 or users_count == 0:
    raise RuntimeError("Landing source files must not be empty")

print(f"Landing files are ready. taxi={taxi_count}, users={users_count}")
