# Databricks notebook source
# MAGIC %md
# MAGIC # 00. Unity Catalog setup
# MAGIC
# MAGIC Creates the `lakehouse` catalog, the `raw_files`, `bronze`, `silver`, and `gold`
# MAGIC schemas, and a managed volume `landing` in `raw_files`.

# COMMAND ----------

CATALOG = "lakehouse"
SCHEMAS = ("raw_files", "bronze", "silver", "gold")
RAW_SCHEMA = "raw_files"
VOLUME_NAME = "landing"
VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME_NAME}"

# COMMAND ----------

spark.sql(
    f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG}
    COMMENT 'Lakehouse practice catalog for raw, bronze, silver, and gold objects'
    """
)
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

for schema_name in SCHEMAS:
    spark.sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema_name}
        COMMENT 'Lakehouse {schema_name} schema'
        """
    )

# COMMAND ----------

spark.sql(
    f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.{VOLUME_NAME}
    COMMENT 'Landing volume for assignment source files and streaming checkpoints'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.{RAW_SCHEMA}"))

# COMMAND ----------

display(dbutils.fs.ls(VOLUME_PATH))

# COMMAND ----------

required_schemas = set(SCHEMAS)
actual_schemas = {
    row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
}
missing_schemas = required_schemas - actual_schemas
if missing_schemas:
    raise RuntimeError(f"Missing schemas in {CATALOG}: {sorted(missing_schemas)}")

volumes = {
    row.volume_name
    for row in spark.sql(f"SHOW VOLUMES IN {CATALOG}.{RAW_SCHEMA}").collect()
}
if VOLUME_NAME not in volumes:
    raise RuntimeError(f"Volume {CATALOG}.{RAW_SCHEMA}.{VOLUME_NAME} was not created")

print(f"Setup complete. Volume path: {VOLUME_PATH}")
