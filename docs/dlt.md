# Delta Live Tables pipeline

This module recreates the notebook pipeline with Delta Live Tables / Lakeflow declarative syntax.

The pipeline writes to separate schemas so the notebook tables, including the `bronze.drivers` Time Travel restore, stay intact.

## Outputs

| Layer | Schema | Objects |
| --- | --- | --- |
| Bronze | `lakehouse.dlt_bronze` | streaming tables `taxi`, `users`, `drivers` |
| Silver | `lakehouse.dlt_silver` | cleansed `taxi`, `users`, `drivers` |
| Gold | `lakehouse.dlt_gold` | `taxi_metrics`, `driver_metrics`, `user_metrics`, `enriched_trips` |

Bronze sources:

- taxi: Auto Loader `cloudFiles` parquet from `/Volumes/lakehouse/raw_files/landing/dlt/taxi`
- users: Auto Loader `cloudFiles` avro from `/Volumes/lakehouse/raw_files/landing/dlt/users`
- drivers: streaming read from `lakehouse.bronze.drivers`

Silver uses `@dlt.expect_or_drop` for the same quality rules as the notebook pipeline and adds the text `description` column.

The taxi source stores pickup and dropoff as `TIMESTAMP_NTZ`. The DLT taxi tables therefore set `delta.feature.timestampNtz = supported`.

Gold recalculates trips and revenue per zone and left-joins trips to driver profiles.

## Prepare

1. Confirm that the landing files and `bronze.drivers` exist.
2. In the Git folder, switch to `feat/dlt-pipeline` or to `dev` after the pull request is merged.
3. Pull the latest commit.
4. Open `notebooks/07_dlt_setup.py`.
5. Attach serverless compute.
6. Run all cells. The notebook also drops leftover `dlt_*` tables from a failed pipeline update.

## Create and run the pipeline

1. Open **Jobs & Pipelines**.
2. Click **New** → **ETL Pipeline** (this is the current **Create Pipeline** flow).
3. Name the pipeline `lakehouse_dlt`.
4. Set the default catalog to `lakehouse` and the default schema to `dlt_bronze`.
5. Choose **Add existing assets**.
6. Select `dlt/pipeline.py` from the Git folder.
7. Keep serverless compute.
8. Start the pipeline and wait until the update succeeds.

The source file is `dlt/pipeline.py`. It uses `@dlt.table` and `@dlt.expect_or_drop`.

## Verify

```sql
SHOW TABLES IN lakehouse.dlt_bronze;
SHOW TABLES IN lakehouse.dlt_silver;
SHOW TABLES IN lakehouse.dlt_gold;

SELECT COUNT(*) FROM lakehouse.dlt_bronze.taxi;
SELECT COUNT(*) FROM lakehouse.dlt_silver.taxi;
SELECT COUNT(*) FROM lakehouse.dlt_gold.enriched_trips;

SELECT description, COUNT(*) FROM lakehouse.dlt_silver.taxi GROUP BY description;
SELECT * FROM lakehouse.dlt_gold.taxi_metrics ORDER BY total_trips DESC LIMIT 20;
SELECT * FROM lakehouse.dlt_gold.driver_metrics;
SELECT driver_id, driver_name, fare_amount, description
FROM lakehouse.dlt_gold.enriched_trips
LIMIT 20;
```

Expected result:

- bronze DLT tables exist as streaming tables
- `dlt_silver.taxi` is smaller than `dlt_bronze.taxi`
- `dlt_silver.taxi.description` contains `Credit Card`, `Cash`, and `Other`
- `dlt_gold.enriched_trips` row count equals `dlt_silver.taxi`
- notebook tables in `bronze`, `silver`, and `gold` are unchanged

## Next module

Create the `innowise` group, grant read access on `gold`, then revoke a privilege. See [docs/security.md](security.md).
