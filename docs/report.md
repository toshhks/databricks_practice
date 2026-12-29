# Workflow JSON report

This module builds a JSON summary of the lakehouse workflow.

## Contents

The report includes:

- generation timestamp, catalog, and schemas
- row counts for notebook and DLT tables
- source and batch ingestion checks
- `bronze.drivers` history, schema evolution, and `RESTORE`
- silver filter checks
- gold clustering columns, `OPTIMIZE` / Z-Order history flags, and `user_metrics` sort order
- enrichment match counts
- DLT pipeline status for `lakehouse_dlt`, `lakehouse_dlt_bundle`, or `[dev ...] lakehouse_dlt_bundle`
- current `innowise` grants after `REVOKE`
- `success` or `failed` for each step and for the whole workflow

## Outputs

| Location | Path |
| --- | --- |
| Landing volume | `/Volumes/lakehouse/raw_files/landing/reports/workflow_report.json` |
| Git folder | `reports/workflow_report.json` |

The Git folder copy is gitignored.

## Run

1. Confirm that gold, enrichment, DLT, and security modules have already succeeded.
2. In the Git folder, switch to `feat/workflow-report` or to `dev` after the report pull request is merged.
3. Pull the latest commit.
4. Open `notebooks/09_workflow_report.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

The notebook prints the JSON and fails if any step is `failed`.

You can also read the volume file:

```python
print(dbutils.fs.head("/Volumes/lakehouse/raw_files/landing/reports/workflow_report.json"))
```

Expected result:

- `overall_status` is `success`
- notebook and DLT row counts are present
- gold clustering columns are present
- `dlt_pipeline.details.pipeline.found` is `true`
- `security_governance.details.select_revoked` is `true`
- `bronze.drivers` currently has no `phone` column

## Next module

Package the notebooks and DLT pipeline with Databricks Asset Bundles. See [docs/bundles.md](bundles.md).
