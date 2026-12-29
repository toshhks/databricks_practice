# Databricks notebook source
# MAGIC %md
# MAGIC # 07. Prepare DLT schemas and landing folders
# MAGIC
# MAGIC Creates `dlt_bronze`, `dlt_silver`, and `dlt_gold`, then copies the source
# MAGIC files into dedicated Auto Loader folders. The notebook medallion tables stay unchanged.

# COMMAND ----------

CATALOG = "lakehouse"
DLT_SCHEMAS = ("dlt_bronze", "dlt_silver", "dlt_gold")
VOLUME_PATH = f"/Volumes/{CATALOG}/raw_files/landing"
TAXI_SOURCE = f"{VOLUME_PATH}/taxi_trips.parquet"
USERS_SOURCE = f"{VOLUME_PATH}/users.avro"
TAXI_DLT_DIR = f"{VOLUME_PATH}/dlt/taxi"
USERS_DLT_DIR = f"{VOLUME_PATH}/dlt/users"
TAXI_DLT_FILE = f"{TAXI_DLT_DIR}/taxi_trips.parquet"
USERS_DLT_FILE = f"{USERS_DLT_DIR}/users.avro"

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

for schema_name in DLT_SCHEMAS:
    spark.sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema_name}
        COMMENT 'DLT replica of the {schema_name.replace("dlt_", "")} layer'
        """
    )

# Recreate leftover DLT objects so timestampNtz tables can be created
# with the required Delta table properties.
for schema_name in DLT_SCHEMAS:
    for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{schema_name}").collect():
        table_name = f"{CATALOG}.{schema_name}.{row.tableName}"
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        spark.sql(f"DROP MATERIALIZED VIEW IF EXISTS {table_name}")

# COMMAND ----------

dbutils.fs.mkdirs(TAXI_DLT_DIR)
dbutils.fs.mkdirs(USERS_DLT_DIR)
dbutils.fs.cp(TAXI_SOURCE, TAXI_DLT_FILE)
dbutils.fs.cp(USERS_SOURCE, USERS_DLT_FILE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
display(dbutils.fs.ls(TAXI_DLT_DIR))
display(dbutils.fs.ls(USERS_DLT_DIR))

# COMMAND ----------

actual_schemas = {
    row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
}
missing_schemas = set(DLT_SCHEMAS) - actual_schemas
if missing_schemas:
    raise RuntimeError(f"Missing DLT schemas: {sorted(missing_schemas)}")

taxi_files = {item.name for item in dbutils.fs.ls(TAXI_DLT_DIR)}
users_files = {item.name for item in dbutils.fs.ls(USERS_DLT_DIR)}
if "taxi_trips.parquet" not in taxi_files:
    raise RuntimeError(f"Taxi Auto Loader folder is missing the parquet file: {TAXI_DLT_DIR}")
if "users.avro" not in users_files:
    raise RuntimeError(f"Users Auto Loader folder is missing the avro file: {USERS_DLT_DIR}")

bronze_drivers = spark.table(f"{CATALOG}.bronze.drivers")
if bronze_drivers.count() == 0:
    raise RuntimeError("bronze.drivers is empty; rerun notebook 03 before the DLT pipeline")

print("DLT setup complete.")
print(f"Taxi Auto Loader path: {TAXI_DLT_DIR}")
print(f"Users Auto Loader path: {USERS_DLT_DIR}")
