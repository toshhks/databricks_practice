# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Prepare mock source files
# MAGIC
# MAGIC Generates mock `taxi_trips.parquet` and `users.avro` only when the landing
# MAGIC volume does not already contain the assignment source files.
# MAGIC If those files already exist, stop and run `notebooks/01_check_sources.py`.

# COMMAND ----------

import sys

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

CATALOG = "lakehouse"
RAW_SCHEMA = "raw_files"
VOLUME_NAME = "landing"
VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME_NAME}"
TAXI_FILE_PATH = f"{VOLUME_PATH}/taxi_trips.parquet"
USERS_FILE_PATH = f"{VOLUME_PATH}/users.avro"
TAXI_TMP_PATH = f"{VOLUME_PATH}/_tmp_taxi_parquet"
USERS_TMP_PATH = f"{VOLUME_PATH}/_tmp_users_avro"

# COMMAND ----------

existing_files = set()
try:
    existing_files = {item.name.rstrip("/") for item in dbutils.fs.ls(VOLUME_PATH)}
except Exception:
    existing_files = set()

if "taxi_trips.parquet" in existing_files or "users.avro" in existing_files:
    raise RuntimeError(
        "Landing already contains taxi_trips.parquet or users.avro. "
        "Do not run notebooks/01_prepare_sources.py because it overwrites assignment files. "
        "Run notebooks/01_check_sources.py instead."
    )

# COMMAND ----------

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
repo_root = "/Workspace" + "/".join(notebook_path.split("/")[:-2])
src_path = f"{repo_root}/src"
if src_path not in sys.path:
    sys.path.append(src_path)

from lakehouse.mock_sources import generate_taxi_rows, generate_user_rows

# COMMAND ----------

taxi_schema = StructType(
    [
        StructField("trip_id", IntegerType(), False),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("tpep_pickup_datetime", StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
    ]
)

users_schema = StructType(
    [
        StructField("user_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("signup_ts", StringType(), True),
    ]
)

taxi_rows = generate_taxi_rows()
user_rows = generate_user_rows()
taxi_df = spark.createDataFrame(taxi_rows, schema=taxi_schema)
users_df = spark.createDataFrame(user_rows, schema=users_schema)

print(f"Generated taxi rows: {taxi_df.count()}")
print(f"Generated user rows: {users_df.count()}")

# COMMAND ----------

def first_data_file(directory: str, suffix: str) -> str:
    matches = [
        item.path
        for item in dbutils.fs.ls(directory)
        if item.name.endswith(suffix) and not item.name.startswith("_")
    ]
    if not matches:
        raise FileNotFoundError(f"No {suffix} file found in {directory}")
    return matches[0]


dbutils.fs.rm(TAXI_TMP_PATH, True)
dbutils.fs.rm(USERS_TMP_PATH, True)
dbutils.fs.rm(TAXI_FILE_PATH, True)
dbutils.fs.rm(USERS_FILE_PATH, True)

taxi_df.coalesce(1).write.mode("overwrite").parquet(TAXI_TMP_PATH)
users_df.coalesce(1).write.mode("overwrite").format("avro").save(USERS_TMP_PATH)

dbutils.fs.cp(first_data_file(TAXI_TMP_PATH, ".parquet"), TAXI_FILE_PATH)
dbutils.fs.cp(first_data_file(USERS_TMP_PATH, ".avro"), USERS_FILE_PATH)

dbutils.fs.rm(TAXI_TMP_PATH, True)
dbutils.fs.rm(USERS_TMP_PATH, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

display(dbutils.fs.ls(VOLUME_PATH))

# COMMAND ----------

taxi_read = spark.read.parquet(TAXI_FILE_PATH)
users_read = spark.read.format("avro").load(USERS_FILE_PATH)

print("Taxi schema:")
taxi_read.printSchema()
print("Users schema:")
users_read.printSchema()

display(taxi_read.limit(10))
display(users_read.limit(10))

# COMMAND ----------

volume_files = {item.name.rstrip("/") for item in dbutils.fs.ls(VOLUME_PATH)}
if "taxi_trips.parquet" not in volume_files:
    raise RuntimeError("taxi_trips.parquet is missing from the landing volume")
if "users.avro" not in volume_files:
    raise RuntimeError("users.avro is missing from the landing volume")

taxi_count = taxi_read.count()
users_count = users_read.count()
if taxi_count != len(taxi_rows):
    raise RuntimeError(f"Taxi row count mismatch: file={taxi_count}, generated={len(taxi_rows)}")
if users_count != len(user_rows):
    raise RuntimeError(f"Users row count mismatch: file={users_count}, generated={len(user_rows)}")

invalid_taxi = taxi_read.filter(
    "passenger_count <= 0 OR trip_distance <= 0 OR fare_amount <= 0"
).count()
null_user_names = users_read.filter("name IS NULL").count()
if invalid_taxi == 0:
    raise RuntimeError("Taxi mock data must include invalid rows for silver filters")
if null_user_names == 0:
    raise RuntimeError("Users mock data must include null names for silver filters")

print(f"Landing files are ready. taxi={taxi_count}, users={users_count}")
print(f"Taxi path: {TAXI_FILE_PATH}")
print(f"Users path: {USERS_FILE_PATH}")
