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
ROWS_PER_BATCH = 40
STREAM_RUNS = 3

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
    # Serverless notebooks do not support ProcessingTime triggers.
    # rate-micro-batch + availableNow keeps Structured Streaming, checkpoints,
    # and foreachBatch while remaining compatible with this cluster type.
    rate_stream = (
        spark.readStream.format("rate-micro-batch")
        .option("rowsPerBatch", ROWS_PER_BATCH)
        .load()
    )
    return (
        rate_stream.writeStream.foreachBatch(write_drivers_batch(include_phone, schema))
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )


def run_driver_stream(include_phone: bool, checkpoint_path: str, runs: int = STREAM_RUNS) -> int:
    previous_count = (
        spark.table(BRONZE_DRIVERS_TABLE).count()
        if spark.catalog.tableExists(BRONZE_DRIVERS_TABLE)
        else 0
    )
    for run_number in range(1, runs + 1):
        query = start_driver_stream(include_phone, checkpoint_path)
        query.awaitTermination()
        current_count = spark.table(BRONZE_DRIVERS_TABLE).count()
        if current_count <= previous_count:
            raise RuntimeError(
                f"{BRONZE_DRIVERS_TABLE} did not grow on streaming run {run_number}"
            )
        print(
            f"Streaming run {run_number}/{runs}: "
            f"{BRONZE_DRIVERS_TABLE} rows {previous_count} -> {current_count}"
        )
        previous_count = current_count
    return previous_count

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

count_after_v1 = run_driver_stream(include_phone=False, checkpoint_path=CHECKPOINT_V1)
print(f"Stream v1 ingested drivers. bronze.drivers rows: {count_after_v1}")
display(spark.table(BRONZE_DRIVERS_TABLE).limit(10))
display(dbutils.fs.ls(CHECKPOINT_V1))

# COMMAND ----------

version_before_phone = current_table_version()
print(f"Stream v1 finished. Version before phone: {version_before_phone}")
print("Columns after v1:", table_columns())
if "phone" in table_columns():
    raise RuntimeError("phone must not exist before schema evolution")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream v2: add phone and enable schema evolution

# COMMAND ----------

count_after_v2 = run_driver_stream(include_phone=True, checkpoint_path=CHECKPOINT_V2)
print(f"Stream v2 ingested drivers. bronze.drivers rows: {count_after_v2}")
print("Columns after v2:", table_columns())
display(spark.table(BRONZE_DRIVERS_TABLE).limit(10))

# COMMAND ----------

if "phone" not in table_columns():
    raise RuntimeError("Schema evolution failed: phone column is missing")
print("Stream v2 finished. phone column is present.")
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
