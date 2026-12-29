"""Lakeflow / DLT replica of the notebook medallion pipeline.

Bronze tables are streaming tables. Silver and gold tables apply the same
cleansing, aggregation, and enrichment rules as the notebooks, but publish to
separate dlt_* schemas so the notebook Time Travel demo stays intact.
"""

import dlt
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = "lakehouse"
TAXI_LANDING_DIR = f"/Volumes/{CATALOG}/raw_files/landing/dlt/taxi"
USERS_LANDING_DIR = f"/Volumes/{CATALOG}/raw_files/landing/dlt/users"
NOTEBOOK_BRONZE_DRIVERS = f"{CATALOG}.bronze.drivers"

BRONZE_TAXI = f"{CATALOG}.dlt_bronze.taxi"
BRONZE_USERS = f"{CATALOG}.dlt_bronze.users"
BRONZE_DRIVERS = f"{CATALOG}.dlt_bronze.drivers"
SILVER_TAXI = f"{CATALOG}.dlt_silver.taxi"
SILVER_USERS = f"{CATALOG}.dlt_silver.users"
SILVER_DRIVERS = f"{CATALOG}.dlt_silver.drivers"
GOLD_TAXI_METRICS = f"{CATALOG}.dlt_gold.taxi_metrics"
GOLD_DRIVER_METRICS = f"{CATALOG}.dlt_gold.driver_metrics"
GOLD_USER_METRICS = f"{CATALOG}.dlt_gold.user_metrics"
GOLD_ENRICHED_TRIPS = f"{CATALOG}.dlt_gold.enriched_trips"

# NYC taxi parquet stores pickup/dropoff as TIMESTAMP_NTZ.
TIMESTAMP_NTZ_PROPERTIES = {"delta.feature.timestampNtz": "supported"}


@dlt.table(
    name=BRONZE_TAXI,
    comment="Streaming bronze taxi trips loaded from the landing volume",
    table_properties=TIMESTAMP_NTZ_PROPERTIES,
)
def bronze_taxi():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(TAXI_LANDING_DIR)
    )


@dlt.table(
    name=BRONZE_USERS,
    comment="Streaming bronze users loaded from the landing volume",
)
def bronze_users():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "avro")
        .load(USERS_LANDING_DIR)
    )


@dlt.table(
    name=BRONZE_DRIVERS,
    comment="Streaming bronze drivers copied from the notebook Faker table",
)
def bronze_drivers():
    return spark.readStream.table(NOTEBOOK_BRONZE_DRIVERS)


@dlt.table(
    name=SILVER_TAXI,
    comment="Cleansed taxi trips with payment description",
    table_properties=TIMESTAMP_NTZ_PROPERTIES,
)
@dlt.expect_or_drop("valid_passenger_count", "passenger_count > 0")
@dlt.expect_or_drop("valid_trip_distance", "trip_distance > 0")
@dlt.expect_or_drop("valid_fare_amount", "fare_amount > 0")
def silver_taxi():
    return (
        spark.read.table(BRONZE_TAXI)
        .filter(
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


@dlt.table(
    name=SILVER_DRIVERS,
    comment="Cleansed driver profiles with unique driver_id",
)
@dlt.expect_or_drop("valid_experience", "experience > 0")
@dlt.expect_or_drop("valid_rating", "rating BETWEEN 1.0 AND 5.0")
def silver_drivers():
    return (
        spark.read.table(BRONZE_DRIVERS)
        .filter((F.col("experience") > 0) & (F.col("rating").between(1.0, 5.0)))
        .withColumn("ingest_time", F.current_timestamp())
        .dropDuplicates(["driver_id"])
    )


@dlt.table(
    name=SILVER_USERS,
    comment="Cleansed users with registration_date",
)
@dlt.expect_or_drop("valid_name", "name IS NOT NULL")
def silver_users():
    # The assignment Avro file has no registration timestamp.
    return (
        spark.read.table(BRONZE_USERS)
        .filter(F.col("name").isNotNull())
        .withColumn("ingest_time", F.current_timestamp())
        .withColumn("registration_date", F.to_date(F.col("ingest_time")))
        .dropDuplicates()
    )


@dlt.table(
    name=GOLD_TAXI_METRICS,
    comment="Trip counts and revenue by pickup location and payment description",
)
def gold_taxi_metrics():
    return (
        spark.read.table(SILVER_TAXI)
        .groupBy("PULocationID", "description")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("fare_amount"), 2).alias("total_revenue"),
        )
    )


@dlt.table(
    name=GOLD_DRIVER_METRICS,
    comment="Driver counts and average rating by experience level",
)
def gold_driver_metrics():
    return (
        spark.read.table(SILVER_DRIVERS)
        .withColumn(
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


@dlt.table(
    name=GOLD_USER_METRICS,
    comment="User counts per registration date",
)
def gold_user_metrics():
    return (
        spark.read.table(SILVER_USERS)
        .groupBy("registration_date")
        .agg(F.count("*").alias("user_count"))
        .orderBy(F.col("user_count").desc())
    )


@dlt.table(
    name=GOLD_ENRICHED_TRIPS,
    comment="Taxi trips left-joined to driver profiles",
    table_properties=TIMESTAMP_NTZ_PROPERTIES,
)
def gold_enriched_trips():
    taxi = spark.read.table(SILVER_TAXI)
    drivers = spark.read.table(SILVER_DRIVERS)
    driver_ids = (
        drivers.select("driver_id")
        .distinct()
        .withColumn(
            "driver_idx",
            F.row_number().over(Window.orderBy("driver_id")) - F.lit(1),
        )
    )
    driver_count = driver_ids.agg(F.count("*").alias("driver_count"))
    hash_columns = [column for column in taxi.columns if column != "ingest_time"]
    taxi_with_driver = (
        taxi.crossJoin(driver_count)
        .withColumn("trip_hash", F.hash(*[F.col(column) for column in hash_columns]))
        .withColumn(
            "driver_idx",
            F.pmod(F.col("trip_hash"), F.col("driver_count")),
        )
        .drop("driver_count", "trip_hash")
        .join(driver_ids, on="driver_idx", how="left")
        .drop("driver_idx")
    )
    driver_profiles = drivers.select(
        "driver_id",
        F.col("name").alias("driver_name"),
        "car_number",
        F.col("experience").alias("driver_experience"),
        F.col("rating").alias("driver_rating"),
        F.col("timestamp").alias("driver_timestamp"),
    )
    return taxi_with_driver.join(driver_profiles, on="driver_id", how="left")
