# Databricks notebook source
# MAGIC %md
# MAGIC # 09. Workflow JSON report
# MAGIC
# MAGIC Collects row counts and step results from the lakehouse workflow and writes
# MAGIC `workflow_report.json` to the landing volume.

# COMMAND ----------

import json
from datetime import datetime, timezone

CATALOG = "lakehouse"
VOLUME_PATH = f"/Volumes/{CATALOG}/raw_files/landing"
TAXI_FILE_PATH = f"{VOLUME_PATH}/taxi_trips.parquet"
USERS_FILE_PATH = f"{VOLUME_PATH}/users.avro"
REPORT_DIR = f"{VOLUME_PATH}/reports"
VOLUME_REPORT_PATH = f"{REPORT_DIR}/workflow_report.json"
SECURITY_REPORT_PATH = f"{REPORT_DIR}/security_grants.json"
GROUP_NAME = "innowise"

NOTEBOOK_TABLES = (
    f"{CATALOG}.bronze.taxi",
    f"{CATALOG}.bronze.users",
    f"{CATALOG}.bronze.drivers",
    f"{CATALOG}.silver.taxi",
    f"{CATALOG}.silver.users",
    f"{CATALOG}.silver.drivers",
    f"{CATALOG}.gold.taxi_metrics",
    f"{CATALOG}.gold.driver_metrics",
    f"{CATALOG}.gold.user_metrics",
    f"{CATALOG}.gold.enriched_trips",
)
DLT_TABLES = (
    f"{CATALOG}.dlt_bronze.taxi",
    f"{CATALOG}.dlt_bronze.users",
    f"{CATALOG}.dlt_bronze.drivers",
    f"{CATALOG}.dlt_silver.taxi",
    f"{CATALOG}.dlt_silver.users",
    f"{CATALOG}.dlt_silver.drivers",
    f"{CATALOG}.dlt_gold.taxi_metrics",
    f"{CATALOG}.dlt_gold.driver_metrics",
    f"{CATALOG}.dlt_gold.user_metrics",
    f"{CATALOG}.dlt_gold.enriched_trips",
)

# COMMAND ----------

def table_exists(table_name: str) -> bool:
    try:
        spark.table(table_name)
        return True
    except Exception:
        return False


def row_count(table_name: str):
    if not table_exists(table_name):
        return None
    return spark.table(table_name).count()


def table_columns(table_name: str) -> list[str]:
    if not table_exists(table_name):
        return []
    return spark.table(table_name).columns


def step_result(name: str, success: bool, details: dict) -> dict:
    return {
        "step": name,
        "status": "success" if success else "failed",
        "details": details,
    }


def grants_for_group(rows: list[dict], principal: str) -> set[str]:
    privileges = set()
    for row in rows:
        row_principal = str(row.get("Principal") or row.get("principal") or "")
        action = str(
            row.get("ActionType") or row.get("action_type") or row.get("privilege") or ""
        )
        if row_principal.lower() == principal.lower() and action:
            privileges.add(action.upper().replace(" ", "_"))
    return privileges


def load_json_if_exists(path: str):
    try:
        payload = dbutils.fs.head(path, 1024 * 1024)
        return json.loads(payload)
    except Exception:
        return None


def is_lakehouse_dlt_pipeline(name: str | None) -> bool:
    if not name:
        return False
    return "lakehouse_dlt" in name.lower()


def dlt_pipeline_status() -> dict:
    result = {
        "pipeline_name": None,
        "accepted_names": [
            "lakehouse_dlt",
            "lakehouse_dlt_bundle",
            "[dev ...] lakehouse_dlt_bundle",
        ],
        "found": False,
    }
    try:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()
        matches = [
            pipeline
            for pipeline in client.pipelines.list_pipelines()
            if is_lakehouse_dlt_pipeline(pipeline.name)
        ]
        if not matches:
            return result

        preferred = next(
            (
                pipeline
                for pipeline in matches
                if pipeline.name and "lakehouse_dlt_bundle" in pipeline.name.lower()
            ),
            matches[0],
        )
        result["found"] = True
        result["pipeline_name"] = preferred.name
        result["pipeline_id"] = preferred.pipeline_id
        result["state"] = str(preferred.state) if preferred.state else None
        result["matched_pipelines"] = [pipeline.name for pipeline in matches]
        latest = client.pipelines.get(preferred.pipeline_id).latest_updates
        if latest:
            update = latest[0]
            result["latest_update_id"] = update.update_id
            result["latest_update_state"] = str(update.state)
    except Exception as error:
        result["error"] = str(error)
    return result

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

schemas = [row.databaseName for row in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()]
notebook_counts = {table_name: row_count(table_name) for table_name in NOTEBOOK_TABLES}
dlt_counts = {table_name: row_count(table_name) for table_name in DLT_TABLES}

# COMMAND ----------

source_files = {item.name for item in dbutils.fs.ls(VOLUME_PATH)}
taxi_source_count = spark.read.parquet(TAXI_FILE_PATH).count()
users_source_count = spark.read.format("avro").load(USERS_FILE_PATH).count()

setup_ok = all(
    schema_name in schemas
    for schema_name in ("raw_files", "bronze", "silver", "gold")
)
sources_ok = "taxi_trips.parquet" in source_files and "users.avro" in source_files
batch_ok = (
    notebook_counts[f"{CATALOG}.bronze.taxi"] == taxi_source_count
    and notebook_counts[f"{CATALOG}.bronze.users"] == users_source_count
)

# COMMAND ----------

drivers_history = []
if table_exists(f"{CATALOG}.bronze.drivers"):
    drivers_history = [
        row.asDict()
        for row in spark.sql(f"DESCRIBE HISTORY {CATALOG}.bronze.drivers").collect()
    ]

history_versions = [row.get("version") for row in drivers_history]
history_operations = [str(row.get("operation") or "") for row in drivers_history]
phone_in_current_drivers = "phone" in table_columns(f"{CATALOG}.bronze.drivers")
restore_seen = any("RESTORE" in operation.upper() for operation in history_operations)
schema_evolution_seen = restore_seen or any(
    "phone" in str(row.get("operationParameters") or {}).lower()
    or "mergeSchema" in str(row.get("operationParameters") or {})
    for row in drivers_history
)
streaming_ok = (
    (notebook_counts[f"{CATALOG}.bronze.drivers"] or 0) > 0
    and not phone_in_current_drivers
    and restore_seen
)

# COMMAND ----------

silver_taxi = spark.table(f"{CATALOG}.silver.taxi") if table_exists(f"{CATALOG}.silver.taxi") else None
silver_drivers = (
    spark.table(f"{CATALOG}.silver.drivers")
    if table_exists(f"{CATALOG}.silver.drivers")
    else None
)
silver_users = spark.table(f"{CATALOG}.silver.users") if table_exists(f"{CATALOG}.silver.users") else None

invalid_silver_taxi = None
invalid_silver_drivers = None
null_silver_users = None
if silver_taxi is not None:
    invalid_silver_taxi = silver_taxi.filter(
        "passenger_count <= 0 OR trip_distance <= 0 OR fare_amount <= 0"
    ).count()
if silver_drivers is not None:
    invalid_silver_drivers = silver_drivers.filter(
        "experience <= 0 OR rating < 1.0 OR rating > 5.0"
    ).count()
if silver_users is not None:
    null_silver_users = silver_users.filter("name IS NULL").count()

silver_ok = (
    silver_taxi is not None
    and silver_drivers is not None
    and silver_users is not None
    and (notebook_counts[f"{CATALOG}.silver.taxi"] or 0) > 0
    and (notebook_counts[f"{CATALOG}.silver.drivers"] or 0) > 0
    and (notebook_counts[f"{CATALOG}.silver.users"] or 0) > 0
    and invalid_silver_taxi == 0
    and invalid_silver_drivers == 0
    and null_silver_users == 0
    and "description" in silver_taxi.columns
    and "ingest_time" in silver_taxi.columns
    and "ingest_time" in silver_drivers.columns
    and "ingest_time" in silver_users.columns
    and "registration_date" in silver_users.columns
)

# COMMAND ----------

taxi_metrics_detail = {}
if table_exists(f"{CATALOG}.gold.taxi_metrics"):
    taxi_metrics_detail = spark.sql(
        f"DESCRIBE DETAIL {CATALOG}.gold.taxi_metrics"
    ).collect()[0].asDict()

clustering_columns = taxi_metrics_detail.get("clusteringColumns") or []
gold_history_ops = {}
gold_history_rows = {}
for table_name in (
    f"{CATALOG}.gold.taxi_metrics",
    f"{CATALOG}.gold.driver_metrics",
    f"{CATALOG}.gold.user_metrics",
):
    if table_exists(table_name):
        gold_history_rows[table_name] = [
            row.asDict()
            for row in spark.sql(f"DESCRIBE HISTORY {table_name}").collect()
        ]
        gold_history_ops[table_name] = [
            str(row.get("operation") or "")
            for row in gold_history_rows[table_name]
        ]

def history_has_optimize(history_rows: list[dict]) -> bool:
    return any("OPTIMIZE" in str(row.get("operation") or "").upper() for row in history_rows)


def history_has_zorder(history_rows: list[dict]) -> bool:
    for row in history_rows:
        blob = f"{row.get('operation') or ''} {row.get('operationParameters') or {}}".upper()
        if "ZORDER" in blob:
            return True
    return False


gold_optimize_ok = all(
    history_has_optimize(gold_history_rows.get(table_name, []))
    for table_name in (
        f"{CATALOG}.gold.taxi_metrics",
        f"{CATALOG}.gold.driver_metrics",
        f"{CATALOG}.gold.user_metrics",
    )
)
gold_zorder_ok = history_has_zorder(
    gold_history_rows.get(f"{CATALOG}.gold.driver_metrics", [])
)
ordered_user_counts = []
if table_exists(f"{CATALOG}.gold.user_metrics"):
    ordered_user_counts = [
        row.user_count
        for row in spark.sql(
            f"SELECT user_count FROM {CATALOG}.gold.user_metrics ORDER BY user_count DESC"
        ).collect()
    ]
user_metrics_sorted = ordered_user_counts == sorted(ordered_user_counts, reverse=True)

gold_ok = (
    (notebook_counts[f"{CATALOG}.gold.taxi_metrics"] or 0) > 0
    and (notebook_counts[f"{CATALOG}.gold.driver_metrics"] or 0) > 0
    and (notebook_counts[f"{CATALOG}.gold.user_metrics"] or 0) > 0
    and "PULocationID" in clustering_columns
    and "description" in clustering_columns
    and user_metrics_sorted
)

enriched_count = notebook_counts[f"{CATALOG}.gold.enriched_trips"]
silver_taxi_count = notebook_counts[f"{CATALOG}.silver.taxi"]
enriched_matched = None
if table_exists(f"{CATALOG}.gold.enriched_trips"):
    enriched_matched = spark.table(f"{CATALOG}.gold.enriched_trips").filter(
        "driver_id IS NOT NULL AND driver_name IS NOT NULL"
    ).count()
enrichment_ok = (
    enriched_count == silver_taxi_count
    and enriched_matched == enriched_count
    and (enriched_count or 0) > 0
)

# COMMAND ----------

dlt_status = dlt_pipeline_status()
dlt_ok = (
    bool(dlt_status.get("found"))
    and all((dlt_counts[table_name] or 0) > 0 for table_name in DLT_TABLES)
    and (
        dlt_counts[f"{CATALOG}.dlt_gold.enriched_trips"]
        == dlt_counts[f"{CATALOG}.dlt_silver.taxi"]
    )
)

gold_schema_grants = [
    row.asDict() for row in spark.sql(f"SHOW GRANTS ON SCHEMA {CATALOG}.gold").collect()
]
catalog_grants = [
    row.asDict() for row in spark.sql(f"SHOW GRANTS ON CATALOG {CATALOG}").collect()
]
schema_privileges = grants_for_group(gold_schema_grants, GROUP_NAME)
catalog_privileges = grants_for_group(catalog_grants, GROUP_NAME)
security_snapshot = load_json_if_exists(SECURITY_REPORT_PATH)
security_ok = (
    "SELECT" not in schema_privileges
    and ("USE_SCHEMA" in schema_privileges or "USE SCHEMA" in schema_privileges)
    and ("USE_CATALOG" in catalog_privileges or "USE CATALOG" in catalog_privileges)
)

# COMMAND ----------

steps = [
    step_result(
        "setup",
        setup_ok,
        {"schemas": schemas, "volume_path": VOLUME_PATH},
    ),
    step_result(
        "sources",
        sources_ok,
        {
            "taxi_trips_rows": taxi_source_count,
            "users_rows": users_source_count,
        },
    ),
    step_result(
        "batch_ingestion",
        batch_ok,
        {
            "bronze_taxi": notebook_counts[f"{CATALOG}.bronze.taxi"],
            "bronze_users": notebook_counts[f"{CATALOG}.bronze.users"],
        },
    ),
    step_result(
        "streaming_time_travel_restore",
        streaming_ok,
        {
            "bronze_drivers": notebook_counts[f"{CATALOG}.bronze.drivers"],
            "current_columns": table_columns(f"{CATALOG}.bronze.drivers"),
            "phone_present": phone_in_current_drivers,
            "history_versions": history_versions,
            "history_operations": history_operations,
            "schema_evolution_seen": schema_evolution_seen,
            "restore_seen": restore_seen,
        },
    ),
    step_result(
        "silver_cleansing",
        silver_ok,
        {
            "bronze_taxi": notebook_counts[f"{CATALOG}.bronze.taxi"],
            "silver_taxi": notebook_counts[f"{CATALOG}.silver.taxi"],
            "bronze_drivers": notebook_counts[f"{CATALOG}.bronze.drivers"],
            "silver_drivers": notebook_counts[f"{CATALOG}.silver.drivers"],
            "bronze_users": notebook_counts[f"{CATALOG}.bronze.users"],
            "silver_users": notebook_counts[f"{CATALOG}.silver.users"],
            "invalid_silver_taxi": invalid_silver_taxi,
            "invalid_silver_drivers": invalid_silver_drivers,
            "null_silver_users": null_silver_users,
        },
    ),
    step_result(
        "gold_aggregations",
        gold_ok,
        {
            "taxi_metrics": notebook_counts[f"{CATALOG}.gold.taxi_metrics"],
            "driver_metrics": notebook_counts[f"{CATALOG}.gold.driver_metrics"],
            "user_metrics": notebook_counts[f"{CATALOG}.gold.user_metrics"],
            "clustering_columns": clustering_columns,
            "history_operations": gold_history_ops,
            "optimize_seen": gold_optimize_ok,
            "zorder_seen": gold_zorder_ok,
            "user_metrics_sorted": user_metrics_sorted,
        },
    ),
    step_result(
        "enrichment",
        enrichment_ok,
        {
            "silver_taxi": silver_taxi_count,
            "enriched_trips": enriched_count,
            "matched_driver_profiles": enriched_matched,
        },
    ),
    step_result(
        "dlt_pipeline",
        dlt_ok,
        {"pipeline": dlt_status, "row_counts": dlt_counts},
    ),
    step_result(
        "security_governance",
        security_ok,
        {
            "group": GROUP_NAME,
            "schema_privileges": sorted(schema_privileges),
            "catalog_privileges": sorted(catalog_privileges),
            "select_revoked": "SELECT" not in schema_privileges,
            "security_snapshot_found": security_snapshot is not None,
        },
    ),
]

report = {
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "catalog": CATALOG,
    "schemas": schemas,
    "row_counts": {
        "notebook": notebook_counts,
        "dlt": dlt_counts,
    },
    "steps": steps,
    "overall_status": (
        "success" if all(step["status"] == "success" for step in steps) else "failed"
    ),
}

report_json = json.dumps(report, indent=2, default=str)
dbutils.fs.mkdirs(REPORT_DIR)
dbutils.fs.put(VOLUME_REPORT_PATH, report_json, overwrite=True)

# COMMAND ----------

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
repo_root = "/Workspace" + "/".join(notebook_path.split("/")[:-2])
reports_dir = f"{repo_root}/reports"
try:
    dbutils.fs.mkdirs(reports_dir)
    dbutils.fs.put(f"{reports_dir}/workflow_report.json", report_json, overwrite=True)
    local_report_path = f"{reports_dir}/workflow_report.json"
except Exception as error:
    local_report_path = f"Git folder write skipped: {error}"

print(report_json)
print(f"Wrote {VOLUME_REPORT_PATH}")
print(f"Repo report: {local_report_path}")

if report["overall_status"] != "success":
    failed_steps = [step["step"] for step in steps if step["status"] != "success"]
    raise RuntimeError(f"Workflow report contains failed steps: {failed_steps}")

print("Workflow report complete.")
