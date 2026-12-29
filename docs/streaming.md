# Streaming drivers, schema evolution, and Time Travel

This module writes a mock Faker stream into `lakehouse.bronze.drivers`, evolves the schema with a `phone` column, then rolls the table back with Time Travel.

## Target objects

| Object | Value |
| --- | --- |
| Table | `lakehouse.bronze.drivers` |
| Checkpoint v1 | `/Volumes/lakehouse/raw_files/landing/checkpoints/bronze_drivers` |
| Checkpoint v2 | `/Volumes/lakehouse/raw_files/landing/checkpoints/bronze_drivers_v2` |

## Stream schema

Version 1 columns:

- `driver_id`
- `name`
- `car_number`
- `experience`
- `rating`
- `timestamp`

`driver_id` is included because later silver and gold steps drop duplicates by driver ID and join trips to driver profiles.

Version 2 adds `phone`.

The generator also emits some `experience <= 0`, ratings outside `[1.0, 5.0]`, and repeated `driver_id` values so the silver filters have rows to remove.

## Run

1. In the Git folder, switch to `feat/streaming-drivers` or to `dev` after the pull request is merged.
2. Pull the latest commit.
3. Open `notebooks/03_streaming_drivers.py`.
4. Attach serverless compute.
5. Run all cells.

The notebook installs Faker and runs Structured Streaming with `availableNow`, which is the trigger supported on serverless compute. Serverless notebooks reject `ProcessingTime`, so the demo uses several `availableNow` micro-batches instead of an unbounded continuous query. Stream v1 writes drivers without `phone`, stream v2 adds `phone` with `mergeSchema`, then the notebook queries `VERSION AS OF` and runs `RESTORE`.

Each stream run must increase `bronze.drivers` row count, and checkpoint files must appear in the landing volume.

Re-running the notebook drops `bronze.drivers`, deletes both checkpoints, and repeats the demo from a clean state.

## Verify

```sql
DESCRIBE TABLE lakehouse.bronze.drivers;
DESCRIBE HISTORY lakehouse.bronze.drivers;
SELECT COUNT(*) FROM lakehouse.bronze.drivers;
LIST '/Volumes/lakehouse/raw_files/landing/checkpoints/bronze_drivers';
```

Expected result after a successful run:

- `bronze.drivers` exists
- checkpoint files exist in the landing volume
- the current table schema does **not** contain `phone`, because `RESTORE` rolled the table back
- history still contains the schema-evolution versions and the restore operation

## Next module

Clean bronze tables and write `silver.taxi`, `silver.drivers`, and `silver.users`. See [docs/silver.md](silver.md).
