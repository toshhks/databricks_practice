# Batch ingestion into bronze

This module reads the landing files from the Unity Catalog volume and writes them as-is into Delta tables.

## Inputs

| Source file | Path |
| --- | --- |
| Taxi trips | `/Volumes/lakehouse/raw_files/landing/taxi_trips.parquet` |
| Users | `/Volumes/lakehouse/raw_files/landing/users.avro` |

## Outputs

| Table | Format | Rule |
| --- | --- | --- |
| `lakehouse.bronze.taxi` | Delta | Same rows and schema as the Parquet file |
| `lakehouse.bronze.users` | Delta | Same rows and schema as the Avro file |

Bronze ingestion does not filter rows, drop duplicates, or add columns.

## Run

1. Confirm that the assignment files are in the landing volume. Run `notebooks/01_check_sources.py` if needed. Do not run `notebooks/01_prepare_sources.py` after those files exist.
2. In the Git folder, switch to `feat/batch-ingestion` or to `dev` after the pull request is merged.
3. Pull the latest commit.
4. Open `notebooks/02_batch_ingestion.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

```sql
SHOW TABLES IN lakehouse.bronze;
SELECT COUNT(*) FROM lakehouse.bronze.taxi;
SELECT COUNT(*) FROM lakehouse.bronze.users;
DESCRIBE TABLE lakehouse.bronze.taxi;
DESCRIBE TABLE lakehouse.bronze.users;
DESCRIBE DETAIL lakehouse.bronze.taxi;
DESCRIBE DETAIL lakehouse.bronze.users;
```

Expected result:

- both tables exist in `bronze`
- `DESCRIBE DETAIL` reports `delta`
- row counts match the landing files
- with the assignment sources, expect `2964624` taxi rows and `2` user rows
- bronze taxi keeps the source Parquet schema, including timestamp columns

## Next module

Generate a mock drivers stream with Faker and write it to `bronze.drivers`. See [docs/streaming.md](streaming.md).
