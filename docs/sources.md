# Source files

This module places the assignment source files in the Unity Catalog volume.

## Target files

| File | Format | Volume path |
| --- | --- | --- |
| Taxi trips | Parquet | `/Volumes/lakehouse/raw_files/landing/taxi_trips.parquet` |
| Users | Avro | `/Volumes/lakehouse/raw_files/landing/users.avro` |

## Assignment schemas

Taxi Parquet is the NYC yellow taxi extract. Bronze ingestion keeps the source schema as-is. Silver uses:

- `passenger_count`
- `trip_distance`
- `fare_amount`
- `payment_type`
- `PULocationID`

Users Avro contains:

- `name`
- `favorite_color`
- `favorite_numbers`

The assignment Avro file has no signup timestamp. Silver therefore sets `registration_date` to the silver load date.

## Required path: keep the assignment files

1. Upload `taxi_trips.parquet` and `users.avro` into `lakehouse.raw_files.landing` if they are not already there.
2. Run `notebooks/01_check_sources.py`.

Do not run `notebooks/01_prepare_sources.py` after the assignment files are in the volume. That notebook generates mock files and overwrites `taxi_trips.parquet` and `users.avro`. The notebook now stops if those files already exist.

The bundle job also uses `notebooks/01_check_sources.py`, not `notebooks/01_prepare_sources.py`.

## Optional path: generate mock files into an empty volume

Use this path only when the landing volume does not contain the assignment files.

```bash
python3 -m pip install -r requirements.txt
python3 scripts/generate_mock_sources.py
```

The script writes gitignored files to `data/generated/`. Upload them to `lakehouse.raw_files.landing`, then run `notebooks/01_check_sources.py`.

Mock users include `user_id`, `name`, `email`, and `signup_ts`. The implemented silver step still writes `registration_date`. For the assignment Avro schema, that date is the load date.

## Verify

In Catalog Explorer open `lakehouse` → `raw_files` → `landing`. Both files must be listed.

`notebooks/01_check_sources.py` reads both files with Spark and checks that they are not empty and that taxi has the columns required by silver and gold.

## Next module

Read the Parquet and Avro files from the volume and write them as-is to `bronze.taxi` and `bronze.users`. See [docs/bronze.md](bronze.md).
