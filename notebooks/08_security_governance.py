# Databricks notebook source
# MAGIC %md
# MAGIC # 08. Security and governance
# MAGIC
# MAGIC Creates the `innowise` group when the workspace API allows it, grants read
# MAGIC access on `gold`, then revokes `SELECT` to demonstrate privilege removal.
# MAGIC
# MAGIC If Free Edition blocks user or group creation from a notebook, create them in
# MAGIC **Settings → Identity and access** and rerun from the grant cells.

# COMMAND ----------

import json
from datetime import datetime, timezone

CATALOG = "lakehouse"
GOLD_SCHEMA = f"{CATALOG}.gold"
GROUP_NAME = "innowise"
USER_EMAIL = "innowise@innowise.com"
REPORT_DIR = f"/Volumes/{CATALOG}/raw_files/landing/reports"
REPORT_PATH = f"{REPORT_DIR}/security_grants.json"

# COMMAND ----------

def try_sdk_identities() -> dict:
    result = {
        "user_created_or_exists": False,
        "group_created_or_exists": False,
        "user_added_to_group": False,
        "sdk_error": None,
    }
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.iam import Patch, PatchOp
    except Exception as error:
        result["sdk_error"] = f"Databricks SDK is unavailable: {error}"
        return result

    client = WorkspaceClient()

    try:
        users = list(client.users.list(filter=f'userName eq "{USER_EMAIL}"'))
        if users:
            user = users[0]
        else:
            user = client.users.create(
                user_name=USER_EMAIL,
                display_name="Innowise",
            )
        result["user_created_or_exists"] = True
    except Exception as error:
        result["sdk_error"] = f"User setup failed: {error}"
        user = None

    try:
        groups = list(client.groups.list(filter=f'displayName eq "{GROUP_NAME}"'))
        if groups:
            group = groups[0]
        else:
            group = client.groups.create(display_name=GROUP_NAME)
        result["group_created_or_exists"] = True
    except Exception as error:
        previous = result["sdk_error"]
        message = f"Group setup failed: {error}"
        result["sdk_error"] = f"{previous}; {message}" if previous else message
        group = None

    if user is not None and group is not None:
        try:
            client.groups.patch(
                id=group.id,
                operations=[
                    Patch(
                        op=PatchOp.ADD,
                        path="members",
                        value=[{"value": user.id}],
                    )
                ],
            )
            result["user_added_to_group"] = True
        except Exception as error:
            previous = result["sdk_error"]
            message = f"Group membership update failed: {error}"
            result["sdk_error"] = f"{previous}; {message}" if previous else message

    return result


def user_is_group_member() -> bool:
    try:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()
        groups = list(client.groups.list(filter=f'displayName eq "{GROUP_NAME}"'))
        if not groups:
            return False
        group = client.groups.get(groups[0].id)
        members = group.members or []
        for member in members:
            display = str(getattr(member, "display", "") or "")
            value = str(getattr(member, "value", "") or "")
            if USER_EMAIL.lower() in display.lower() or USER_EMAIL.lower() in value.lower():
                return True
            ref = str(getattr(member, "ref", "") or "")
            if USER_EMAIL.lower() in ref.lower():
                return True
        users = list(client.users.list(filter=f'userName eq "{USER_EMAIL}"'))
        if not users:
            return False
        user_id = users[0].id
        return any(str(getattr(member, "value", "")) == str(user_id) for member in members)
    except Exception as error:
        print(f"Group membership check skipped: {error}")
        return False


identity_result = try_sdk_identities()
identity_result["user_in_group"] = user_is_group_member()
print(json.dumps(identity_result, indent=2))
if not identity_result["user_created_or_exists"] or not identity_result["group_created_or_exists"]:
    raise RuntimeError(
        "Create user innowise@innowise.com and group innowise in "
        "Settings → Identity and access, then rerun this notebook."
    )
if not identity_result["user_in_group"]:
    raise RuntimeError(
        "User innowise@innowise.com is not a member of group innowise. "
        "Add the user to the group, then rerun this notebook."
    )

# COMMAND ----------

def grants_as_dicts(query: str) -> list[dict]:
    return [row.asDict() for row in spark.sql(query).collect()]


def principal_privileges(rows: list[dict], principal: str) -> set[str]:
    privileges = set()
    for row in rows:
        row_principal = str(row.get("Principal") or row.get("principal") or "")
        action = str(row.get("ActionType") or row.get("action_type") or row.get("privilege") or "")
        if row_principal.lower() == principal.lower() and action:
            privileges.add(action.upper())
    return privileges


spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grants before changes

# COMMAND ----------

grants_before = grants_as_dicts(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant read access on gold

# COMMAND ----------

spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{GROUP_NAME}`")
spark.sql(f"GRANT USE SCHEMA ON SCHEMA {GOLD_SCHEMA} TO `{GROUP_NAME}`")
spark.sql(f"GRANT SELECT ON SCHEMA {GOLD_SCHEMA} TO `{GROUP_NAME}`")

grants_after_grant = grants_as_dicts(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}"))
display(spark.sql(f"SHOW GRANTS ON CATALOG {CATALOG}"))

# COMMAND ----------

granted = principal_privileges(grants_after_grant, GROUP_NAME)
if "SELECT" not in granted:
    raise RuntimeError(
        "SELECT was not granted to group innowise. "
        "Create the group in Settings → Identity and access, then rerun this notebook."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Revoke SELECT on gold

# COMMAND ----------

spark.sql(f"REVOKE SELECT ON SCHEMA {GOLD_SCHEMA} FROM `{GROUP_NAME}`")

grants_after_revoke = grants_as_dicts(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {GOLD_SCHEMA}"))

# COMMAND ----------

revoked = principal_privileges(grants_after_revoke, GROUP_NAME)
if "SELECT" in revoked:
    raise RuntimeError("SELECT is still granted to group innowise after REVOKE")
if "USE SCHEMA" not in revoked and "USE_SCHEMA" not in revoked:
    print("USE SCHEMA is no longer listed for innowise after SELECT revoke.")

# COMMAND ----------

report = {
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "catalog": CATALOG,
    "schema": GOLD_SCHEMA,
    "group": GROUP_NAME,
    "user": USER_EMAIL,
    "identity_setup": identity_result,
    "grants_before": grants_before,
    "grants_after_grant": grants_after_grant,
    "grants_after_revoke": grants_after_revoke,
    "select_granted": True,
    "select_revoked": "SELECT" not in revoked,
}

dbutils.fs.mkdirs(REPORT_DIR)
dbutils.fs.put(REPORT_PATH, json.dumps(report, indent=2, default=str), overwrite=True)

print(f"Wrote {REPORT_PATH}")
print("Security and governance demo complete.")
