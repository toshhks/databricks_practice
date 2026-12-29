# Data enrichment

This module creates `gold.enriched_trips` by attaching driver profiles to taxi trips.

## Why a synthetic `driver_id`

Taxi trips do not contain a driver identifier. The notebook generates one from the set of `driver_id` values that already exist in `silver.drivers`.

The assignment Parquet file has no `trip_id`. The synthetic value is therefore a deterministic hash of the trip attributes, so a rerun produces the same mapping.

## Join

1. Read `silver.taxi` and `silver.drivers`.
2. Add `driver_id` to each trip.
3. `LEFT JOIN` trips to driver profiles on `driver_id`.
4. Write `gold.enriched_trips`.

Driver columns are stored as `driver_name`, `car_number`, `driver_experience`, `driver_rating`, and `driver_timestamp`.

## Run

1. Confirm that silver tables exist and both `silver.taxi` and `silver.drivers` are not empty.
2. In the Git folder, switch to `feat/enriched-trips` or to `dev` after the enrichment pull request is merged.
3. Pull the latest commit.
4. Open `notebooks/06_enrichment.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

```sql
SHOW TABLES IN lakehouse.gold;
SELECT COUNT(*) FROM lakehouse.silver.taxi;
SELECT COUNT(*) FROM lakehouse.gold.enriched_trips;
SELECT driver_id, driver_name, car_number, driver_experience, driver_rating, fare_amount, description
FROM lakehouse.gold.enriched_trips
LIMIT 20;
SELECT COUNT(*) AS matched
FROM lakehouse.gold.enriched_trips
WHERE driver_name IS NOT NULL;
```

Expected result:

- `gold.enriched_trips` exists
- its row count equals `silver.taxi`
- `driver_id` is populated
- some rows have driver attributes from the LEFT JOIN

## Next module

Recreate the pipeline with Delta Live Tables in separate `dlt_*` schemas. See [docs/dlt.md](dlt.md).
