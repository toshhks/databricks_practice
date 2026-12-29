# Workspace and Unity Catalog setup

This document covers the first implementation module: a Databricks workspace, CLI authentication, and the Unity Catalog objects required by the task.

## Target objects

| Object | Name |
| --- | --- |
| Catalog | `lakehouse` |
| Schemas | `raw_files`, `bronze`, `silver`, `gold` |
| Volume | `lakehouse.raw_files.landing` |
| Volume path | `/Volumes/lakehouse/raw_files/landing` |

The volume is managed. Source files and streaming checkpoints land in later modules.

## 1. Create a workspace

1. Open [Databricks Free Edition](https://www.databricks.com/learn/free-edition) or a trial workspace.
2. Sign in with email OTP, Google, or Microsoft.
3. Confirm that a SQL warehouse or serverless compute is available.

Unity Catalog is already enabled. The default catalog is usually `workspace`. This project creates a separate catalog named `lakehouse`.

## 2. Install the Databricks CLI

On Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
databricks --version
```

If `/usr/local/bin` is not writable, install the CLI into `~/.local/bin`.

Authenticate against the workspace host URL:

```bash
databricks auth login --host https://<your-workspace-host>
databricks current-user me
```

Keep the host URL and tokens in the local CLI profile. Do not commit `.databrickscfg` or personal access tokens.

## 3. Import this repository into Databricks

1. In the workspace, open **Workspace**.
2. Create a Git folder that points to `https://github.com/toshhks/databricks_practice.git`.
3. Check out the `dev` branch after the setup pull request is merged, or the `feat/uc-setup` branch while the module is in review.

## 4. Run the setup notebook

1. Open `notebooks/00_setup.py`.
2. Attach serverless compute.
3. Run all cells.

The notebook executes:

```sql
CREATE CATALOG IF NOT EXISTS lakehouse;
CREATE SCHEMA IF NOT EXISTS lakehouse.raw_files;
CREATE SCHEMA IF NOT EXISTS lakehouse.bronze;
CREATE SCHEMA IF NOT EXISTS lakehouse.silver;
CREATE SCHEMA IF NOT EXISTS lakehouse.gold;
CREATE VOLUME IF NOT EXISTS lakehouse.raw_files.landing;
```

If `CREATE CATALOG` fails because the workspace has no metastore-level storage root, create the catalog in Catalog Explorer and keep the same name `lakehouse`. Then rerun the notebook so it can create the schemas and the volume.

## 5. Verify

Run these statements in a SQL editor or in the last cells of the notebook:

```sql
SHOW SCHEMAS IN lakehouse;
SHOW VOLUMES IN lakehouse.raw_files;
LIST '/Volumes/lakehouse/raw_files/landing';
```

Expected result:

- schemas `raw_files`, `bronze`, `silver`, and `gold` exist
- volume `landing` exists in `raw_files`
- `LIST` succeeds; the volume is empty until source files are uploaded

## Next module

Place the assignment `taxi_trips.parquet` and `users.avro` files in the landing volume and verify them with `notebooks/01_check_sources.py`. See [docs/sources.md](sources.md).
