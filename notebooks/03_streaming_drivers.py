# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Streaming drivers, schema evolution, Time Travel, RESTORE
# MAGIC
# MAGIC 1. Stream mock drivers into `bronze.drivers` with a checkpoint in the landing volume.
# MAGIC 2. Restart the stream with a new `phone` column and `mergeSchema`.
# MAGIC 3. Read the table `VERSION AS OF` the pre-phone version.
# MAGIC 4. `RESTORE` the table to that version.

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import sys
import time

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = "lakehouse"
BRONZE_DRIVERS_TABLE = "lakehouse.bronze.drivers"
VOLUME_PATH = "/Volumes/lakehouse/raw_files/landing"
CHECKPOINT_V1 = f"{VOLUME_PATH}/checkpoints/bronze_drivers"
CHECKPOINT_V2 = f"{VOLUME_PATH}/checkpoints/bronze_drivers_v2"
ROWS_PER_SECOND = 5
STREAM_SECONDS = 20

DRIVERS_SCHEMA_V1 = StructType(
    [
        StructField("driver_id", IntegerType(), False),
        StructField("name", StringType(), True),
        StructField("car_number", StringType(), True),
        StructField("experience", IntegerType(), True),
        StructField("rating", DoubleType(), True),
        StructField("timestamp", TimestampType(), True),
    ]
)

DRIVERS_SCHEMA_V2 = StructType(
    DRIVERS_SCHEMA_V1.fields + [StructField("phone", StringType(), True)]
)

# COMMAND ----------

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
repo_root = "/Workspace" + "/".join(notebook_path.split("/")[:-2])
src_path = f"{repo_root}/src"
if src_path not in sys.path:
    sys.path.append(src_path)

from lakehouse.drivers import generate_driver_rows

# COMMAND ----------

def stop_active_streams() -> None:
    for query in spark.streams.active:
        query.stop()


def reset_demo_state() -> None:
    stop_active_streams()
    spark.sql(f"DROP TABLE IF EXISTS {BRONZE_DRIVERS_TABLE}")
    dbutils.fs.rm(CHECKPOINT_V1, True)
    dbutils.fs.rm(CHECKPOINT_V2, True)


def current_table_version() -> int:
    history = spark.sql(f"DESCRIBE HISTORY {BRONZE_DRIVERS_TABLE}")
    return history.agg({"version": "max"}).collect()[0][0]


def table_columns() -> list[str]:
    return spark.table(BRONZE_DRIVERS_TABLE).columns


def write_drivers_batch(include_phone: bool, schema: StructType):
    def _write(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        row_count = batch_df.count()
        rows = generate_driver_rows(
            row_count,
            include_phone=include_phone,
            seed=batch_id + (1000 if include_phone else 0),
        )
        spark_session = batch_df.sparkSession
        output_df = spark_session.createDataFrame(rows, schema=schema)
        (
            output_df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(BRONZE_DRIVERS_TABLE)
        )

    return _write


def start_driver_stream(include_phone: bool, checkpoint_path: str):
    schema = DRIVERS_SCHEMA_V2 if include_phone else DRIVERS_SCHEMA_V1
    rate_stream = (
        spark.readStream.format("rate")
        .option("rowsPerSecond", ROWS_PER_SECOND)
        .load()
    )
    return (
        rate_stream.writeStream.foreachBatch(write_drivers_batch(include_phone, schema))
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="5 seconds")
        .start()
    )


def wait_for_table_growth(previous_count: int, timeout_seconds: int = 45) -> int:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if spark.catalog.tableExists(BRONZE_DRIVERS_TABLE):
            current_count = spark.table(BRONZE_DRIVERS_TABLE).count()
            if current_count > previous_count:
                return current_count
        time.sleep(3)
    raise TimeoutError(
        f"{BRONZE_DRIVERS_TABLE} did not grow beyond {previous_count} rows"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset demo objects

# COMMAND ----------

reset_demo_state()
spark.sql(
    f"""
    CREATE TABLE {BRONZE_DRIVERS_TABLE} (
      driver_id INT,
      name STRING,
      car_number STRING,
      experience INT,
      rating DOUBLE,
      timestamp TIMESTAMP
    )
    USING DELTA
    """
)
print("Created empty bronze.drivers without phone")
print("Columns:", table_columns())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream v1: ingest drivers and verify growth

# COMMAND ----------

query_v1 = start_driver_stream(include_phone=False, checkpoint_path=CHECKPOINT_V1)
count_after_v1 = wait_for_table_growth(previous_count=0)
print(f"Stream v1 is ingesting. bronze.drivers rows: {count_after_v1}")
display(spark.table(BRONZE_DRIVERS_TABLE).limit(10))
display(dbutils.fs.ls(CHECKPOINT_V1))

# COMMAND ----------

query_v1.stop()
query_v1.awaitTermination()
version_before_phone = current_table_version()
print(f"Stopped stream v1. Version before phone: {version_before_phone}")
print("Columns after v1:", table_columns())
if "phone" in table_columns():
    raise RuntimeError("phone must not exist before schema evolution")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream v2: add phone and enable schema evolution

# COMMAND ----------

query_v2 = start_driver_stream(include_phone=True, checkpoint_path=CHECKPOINT_V2)
count_after_v2 = wait_for_table_growth(previous_count=count_after_v1)
print(f"Stream v2 is ingesting. bronze.drivers rows: {count_after_v2}")
print("Columns after v2:", table_columns())
display(spark.table(BRONZE_DRIVERS_TABLE).limit(10))

# COMMAND ----------

query_v2.stop()
query_v2.awaitTermination()
if "phone" not in table_columns():
    raise RuntimeError("Schema evolution failed: phone column is missing")
print("Stopped stream v2. phone column is present.")
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_DRIVERS_TABLE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Time Travel: VERSION AS OF the pre-phone version

# COMMAND ----------

historical_df = spark.sql(
    f"SELECT * FROM {BRONZE_DRIVERS_TABLE} VERSION AS OF {version_before_phone}"
)
print("Historical columns:", historical_df.columns)
display(historical_df.limit(10))
if "phone" in historical_df.columns:
    raise RuntimeError("VERSION AS OF still shows the phone column")
print(f"Time travel to version {version_before_phone} shows the table before phone.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## RESTORE the table to the pre-phone version

# COMMAND ----------

spark.sql(
    f"RESTORE TABLE {BRONZE_DRIVERS_TABLE} TO VERSION AS OF {version_before_phone}"
)
restored_columns = table_columns()
print("Columns after RESTORE:", restored_columns)
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_DRIVERS_TABLE}"))
display(spark.table(BRONZE_DRIVERS_TABLE).limit(10))

if "phone" in restored_columns:
    raise RuntimeError("RESTORE failed: phone column is still present")

print(
    f"RESTORE complete. {BRONZE_DRIVERS_TABLE} is back to version {version_before_phone} without phone."
)
