# Mock source files

This module creates the raw landing files required by the task and places them in the Unity Catalog volume.

## Target files

| File | Format | Volume path |
| --- | --- | --- |
| Taxi trips | Parquet | `/Volumes/lakehouse/raw_files/landing/taxi_trips.parquet` |
| Users | Avro | `/Volumes/lakehouse/raw_files/landing/users.avro` |

## Taxi schema

- `trip_id`
- `passenger_count`
- `trip_distance`
- `fare_amount`
- `payment_type`
- `PULocationID`
- `tpep_pickup_datetime`
- `tpep_dropoff_datetime`

The file includes valid trips plus rows with `passenger_count = 0`, `trip_distance = 0`, `fare_amount = 0`, and duplicate records. `payment_type` uses `1`, `2`, `3`, and `4` so the later silver mapping can produce `Credit Card`, `Cash`, and `Other`.

## Users schema

- `user_id`
- `name`
- `email`
- `signup_ts`

The file includes valid users plus rows with `name = null` and duplicate `user_id` values.

## Recommended path: Databricks notebook

1. In the Git folder, switch to `feat/mock-sources` or to `dev` after the pull request is merged.
2. Pull the latest commit.
3. Open `notebooks/01_prepare_sources.py`.
4. Attach serverless compute.
5. Run all cells.

The notebook writes both files directly into the landing volume. A separate UI upload is not required for this path.

## Alternative path: local generation and UI upload

```bash
python3 -m pip install -r requirements.txt
python3 scripts/generate_mock_sources.py
```

The script writes gitignored files to `data/generated/`. Then upload them in Databricks:

1. **New → Add or upload data → Upload files to a volume**.
2. Select `taxi_trips.parquet` and `users.avro`.
3. Destination volume: `lakehouse.raw_files.landing`.

## Verify

In Catalog Explorer open `lakehouse` → `raw_files` → `landing`. Both files must be listed.

The last cells of `notebooks/01_prepare_sources.py` also read the files with Spark and check row counts, invalid taxi rows, and null user names.

## Next module

Read the Parquet and Avro files from the volume and write them as-is to `bronze.taxi` and `bronze.users`. See [docs/bronze.md](bronze.md).
