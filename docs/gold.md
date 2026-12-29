# Gold aggregations and optimizations

This module reads silver tables and writes business-ready aggregates in `gold`.

## Outputs

### `gold.taxi_metrics`

- group by `PULocationID` and payment `description`
- `total_trips = COUNT(*)`
- `total_revenue = ROUND(SUM(fare_amount), 2)`
- Liquid Clustering on `PULocationID`, `description`

### `gold.driver_metrics`

- group by `experience_level`
- `junior`: experience 1-3
- `mid`: experience 4-8
- `senior`: experience 9+
- `drivers_count`, `avg_rating = ROUND(AVG(rating), 2)`
- `OPTIMIZE ... ZORDER BY (experience_level)`

Liquid Clustering and Z-Order are applied to different tables, as required by the task.

### `gold.user_metrics`

- count users per `registration_date`
- sort by `user_count` descending

Delta tables do not persist physical row order. The notebook writes `gold.user_metrics` with `orderBy(user_count DESC)` and verifies the required order with `SELECT ... ORDER BY user_count DESC`.

## Maintenance

After the tables are written, the notebook runs:

```sql
OPTIMIZE lakehouse.gold.taxi_metrics;
OPTIMIZE lakehouse.gold.driver_metrics ZORDER BY (experience_level);
OPTIMIZE lakehouse.gold.user_metrics;
```

## Run

1. Confirm that silver tables exist and `silver.drivers` is not empty.
2. In the Git folder, switch to `dev` or to the gold fix branch while it is in review.
3. Pull the latest commit.
4. Open `notebooks/05_gold_aggregations.py`.
5. Attach serverless compute.
6. Run all cells.

## Verify

```sql
SHOW TABLES IN lakehouse.gold;
SELECT * FROM lakehouse.gold.taxi_metrics ORDER BY total_trips DESC LIMIT 20;
SELECT * FROM lakehouse.gold.driver_metrics;
SELECT * FROM lakehouse.gold.user_metrics ORDER BY user_count DESC;
DESCRIBE DETAIL lakehouse.gold.taxi_metrics;
DESCRIBE HISTORY lakehouse.gold.taxi_metrics;
DESCRIBE HISTORY lakehouse.gold.driver_metrics;
DESCRIBE HISTORY lakehouse.gold.user_metrics;
```

Expected result:

- all three gold tables exist
- `DESCRIBE DETAIL` for `taxi_metrics` lists clustering columns `PULocationID` and `description`
- `driver_metrics` contains experience levels present in silver
- `user_metrics` is sorted by `user_count` descending
- the notebook runs `OPTIMIZE` on all three gold tables and `ZORDER` on `driver_metrics`
- `DESCRIBE HISTORY` records `OPTIMIZE` / Z-Order when files are rewritten; Databricks can skip a history entry when the command is a no-op on already compact files

## Next module

Create `gold.enriched_trips` by adding a synthetic `driver_id` to taxi trips and joining driver profiles. See [docs/enrichment.md](enrichment.md).
