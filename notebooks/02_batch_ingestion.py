# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Batch ingestion into bronze
# MAGIC
# MAGIC Reads `taxi_trips.parquet` and `users.avro` from the landing volume and writes
# MAGIC them as-is to Delta tables `bronze.taxi` and `bronze.users`.

# COMMAND ----------

CATALOG = "lakehouse"
BRONZE_SCHEMA = "bronze"
VOLUME_PATH = f"/Volumes/{CATALOG}/raw_files/landing"
TAXI_FILE_PATH = f"{VOLUME_PATH}/taxi_trips.parquet"
USERS_FILE_PATH = f"{VOLUME_PATH}/users.avro"
BRONZE_TAXI_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.taxi"
BRONZE_USERS_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.users"

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {BRONZE_SCHEMA}")

# Recreate bronze tables so a schema change from mock files to the source
# Parquet/Avro files can enable Delta features such as timestampNtz.
spark.sql(f"DROP TABLE IF EXISTS {BRONZE_TAXI_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {BRONZE_USERS_TABLE}")

taxi_source = spark.read.parquet(TAXI_FILE_PATH)
users_source = spark.read.format("avro").load(USERS_FILE_PATH)

print(f"Source taxi rows: {taxi_source.count()}")
print(f"Source users rows: {users_source.count()}")

# COMMAND ----------

(
    taxi_source.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_TAXI_TABLE)
)

(
    users_source.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(BRONZE_USERS_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

taxi_bronze = spark.table(BRONZE_TAXI_TABLE)
users_bronze = spark.table(BRONZE_USERS_TABLE)

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{BRONZE_SCHEMA}"))
display(taxi_bronze.limit(10))
display(users_bronze.limit(10))

# COMMAND ----------

taxi_source_count = taxi_source.count()
users_source_count = users_source.count()
taxi_bronze_count = taxi_bronze.count()
users_bronze_count = users_bronze.count()

if taxi_bronze_count != taxi_source_count:
    raise RuntimeError(
        f"{BRONZE_TAXI_TABLE} row count {taxi_bronze_count} != source {taxi_source_count}"
    )
if users_bronze_count != users_source_count:
    raise RuntimeError(
        f"{BRONZE_USERS_TABLE} row count {users_bronze_count} != source {users_source_count}"
    )

def schema_signature(dataframe):
    return [(field.name, field.dataType.simpleString()) for field in dataframe.schema.fields]


if schema_signature(taxi_bronze) != schema_signature(taxi_source):
    raise RuntimeError(f"{BRONZE_TAXI_TABLE} schema does not match the parquet source")
if schema_signature(users_bronze) != schema_signature(users_source):
    raise RuntimeError(f"{BRONZE_USERS_TABLE} schema does not match the avro source")

taxi_detail = spark.sql(f"DESCRIBE DETAIL {BRONZE_TAXI_TABLE}").collect()[0]
users_detail = spark.sql(f"DESCRIBE DETAIL {BRONZE_USERS_TABLE}").collect()[0]
if taxi_detail.format.lower() != "delta" or users_detail.format.lower() != "delta":
    raise RuntimeError("Bronze tables must be stored as Delta")

print(f"{BRONZE_TAXI_TABLE}: {taxi_bronze_count} rows, format={taxi_detail.format}")
print(f"{BRONZE_USERS_TABLE}: {users_bronze_count} rows, format={users_detail.format}")
print("Batch ingestion complete. Bronze tables match the landing files as-is.")
