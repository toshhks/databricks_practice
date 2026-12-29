# Silver cleansing

This module reads bronze tables, applies the task cleaning rules, and writes Delta tables in `silver`.

## Inputs

| Table | Notes |
| --- | --- |
| `lakehouse.bronze.taxi` | NYC yellow taxi Parquet ingested as-is |
| `lakehouse.bronze.drivers` | Restored Faker stream without `phone` |
| `lakehouse.bronze.users` | Assignment Avro file with `name`, `favorite_color`, `favorite_numbers` |

## Rules

### `silver.taxi`

- keep rows with `passenger_count > 0`, `trip_distance > 0`, and `fare_amount > 0`
- add `description`: `1 = Credit Card`, `2 = Cash`, otherwise `Other`
- add `ingest_time = current_timestamp()`
- drop duplicate records

### `silver.drivers`

- keep rows with `experience > 0` and `rating` between `1.0` and `5.0`
- add `ingest_time`
- drop duplicates by `driver_id`

### `silver.users`

- drop rows where `name` is null
- add `ingest_time`
- add `registration_date`
- drop duplicate records

The assignment `users.avro` file has `name`, `favorite_color`, and `favorite_numbers`, and no registration timestamp. `registration_date` is therefore set to the silver load date. This keeps the required `registration_date` column for `gold.user_metrics`.

## Run

1. Confirm that bronze tables exist and `bronze.drivers` was restored.
2. In the Git folder, switch to `feat/silver-cleansing` or to `dev` after the pull request is merged.
3. Pull the latest commit.
4. Open `notebooks/04_silver_cleansing.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

```sql
SHOW TABLES IN lakehouse.silver;
SELECT COUNT(*) FROM lakehouse.silver.taxi;
SELECT COUNT(*) FROM lakehouse.silver.drivers;
SELECT COUNT(*) FROM lakehouse.silver.users;
SELECT description, COUNT(*) FROM lakehouse.silver.taxi GROUP BY description;
```

Expected result:

- silver row counts are lower than or equal to bronze
- `silver.taxi.description` contains `Credit Card`, `Cash`, and `Other`
- `silver.drivers` has unique `driver_id` values
- `silver.users` keeps `Alyssa` and `Ben`

## Next module

Build gold aggregates and apply Liquid Clustering, Z-Order, and `OPTIMIZE`. See [docs/gold.md](gold.md).
