# Databricks Asset Bundles

This module packages the lakehouse notebooks and DLT pipeline as a Declarative Automation Bundle.

## Files

| File | Role |
| --- | --- |
| `databricks.yml` | Bundle name, catalog variable, `dev` and `prod` targets |
| `resources/lakehouse_job.yml` | Serverless job with the workflow tasks |
| `resources/dlt_pipeline.yml` | Serverless DLT pipeline that runs `dlt/pipeline.py` |
| `notebooks/01_check_sources.py` | Confirms landing files exist without overwriting them |

`notebooks/01_prepare_sources.py` is intentionally left out of the job. That notebook generates mock files and would overwrite the assignment Parquet and Avro files.

## Job order

1. `00_setup`
2. `01_check_sources`
3. `02_batch_ingestion`
4. `03_streaming_drivers`
5. `04_silver_cleansing`
6. `05_gold_aggregations`
7. `06_enrichment`
8. `07_dlt_setup`
9. DLT pipeline `lakehouse_dlt_bundle`
10. `08_security_governance`
11. `09_workflow_report`

A full job run rebuilds bronze, silver, and gold tables.

## Prerequisites

Install the Databricks CLI and authenticate:

```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
databricks --version

If `/usr/local/bin` is not writable, install the CLI into `~/.local/bin` instead of using `sudo`.
databricks auth login --host https://<your-workspace-host>
databricks current-user me
```

Keep the host URL and tokens in the local CLI profile. Do not put secrets in bundle YAML.

## Deploy

From the repository root:

```bash
databricks bundle validate
databricks bundle deploy -t dev
```

The `dev` target uses development mode. Resource names are prefixed with the current user.

## Run

Validate and deploy first. Run the full workflow only if you want to rebuild the lakehouse tables:

```bash
databricks bundle run lakehouse_workflow -t dev
```

The DLT pipeline can also be started from Jobs & Pipelines after deploy.

Free Edition allows one active pipeline per pipeline type. If a pipeline update is already running, wait for it to finish before starting the bundle pipeline.

## Verify

1. Open **Jobs & Pipelines**.
2. Confirm that job `lakehouse_workflow` and pipeline `lakehouse_dlt_bundle` exist. In `dev` they include a `[dev ...]` prefix.
3. After a job run, check `reports/workflow_report.json` in the landing volume and confirm `"overall_status": "success"`.

## Next module

After the compliance fixes are merged into `dev`, open a release pull request from `dev` into `main`.
