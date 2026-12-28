"""Unity Catalog names used by every pipeline step."""

CATALOG = "lakehouse"

RAW_SCHEMA = "raw_files"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"

SCHEMAS = (RAW_SCHEMA, BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA)

VOLUME_NAME = "landing"
VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME_NAME}"

TAXI_FILE_NAME = "taxi_trips.parquet"
USERS_FILE_NAME = "users.avro"
TAXI_FILE_PATH = f"{VOLUME_PATH}/{TAXI_FILE_NAME}"
USERS_FILE_PATH = f"{VOLUME_PATH}/{USERS_FILE_NAME}"

DRIVERS_CHECKPOINT_PATH = f"{VOLUME_PATH}/checkpoints/bronze_drivers"
