# Databricks Lakehouse Practice

Practice project that implements a Databricks Unified Lakehouse pipeline: Unity Catalog setup, batch and streaming ingestion, Delta Time Travel, medallion tables, Delta Live Tables, governance, a JSON workflow report, and Databricks Asset Bundles.

## Stack

| Component | Role |
| --- | --- |
| Databricks | Lakehouse platform and compute |
| Unity Catalog | Catalog, schemas, volume, grants |
| Delta Lake | Bronze, silver, and gold tables |
| Structured Streaming | Mock drivers ingestion |
| Delta Live Tables | Declarative replica of the pipeline |
| Databricks Asset Bundles | Packaging and deployment |

## Repository layout

```text
.
├── README.md
├── databricks.yml
├── resources/            # Bundle jobs and DLT pipeline
├── docs/                 # Setup, GitFlow, runbook
├── scripts/              # Mock source file generation
├── src/lakehouse/        # Shared Python modules
├── notebooks/            # Step-by-step Databricks notebooks
├── dlt/                  # Delta Live Tables pipeline
├── data/source/          # Assignment parquet/avro copies (gitignored)
├── data/generated/       # Optional local mock parquet/avro (gitignored)
└── reports/              # Workflow JSON report (gitignored)
```

## Branching

- `main` — stable. No direct commits. Updated only by pull requests from `dev`.
- `dev` — integration branch. All feature work merges here first.
- Feature branches — created from `dev`, named with prefixes such as `feat/`, `fix/`, `chore/`, `test/`, `docs/`, `refactor/`.

All commit messages, README text, comments, and pull request descriptions are written in English. Use Conventional Commits (for example `chore: initialize repository`).

See [docs/gitflow.md](docs/gitflow.md) for the full workflow.

## Setup

Workspace creation, CLI login, and Unity Catalog objects are described in [docs/setup.md](docs/setup.md). Run `notebooks/00_setup.py` to create the `lakehouse` catalog, the four schemas, and the `landing` volume.

Assignment `taxi_trips.parquet` and `users.avro` files are described in [docs/sources.md](docs/sources.md). Upload them to the landing volume if needed, then run `notebooks/01_check_sources.py`. Do not run `notebooks/01_prepare_sources.py` after the assignment files are in the volume: that notebook overwrites them.

Batch ingestion into `bronze.taxi` and `bronze.users` is described in [docs/bronze.md](docs/bronze.md). Run `notebooks/02_batch_ingestion.py` after the landing files exist.

Drivers streaming, schema evolution, Time Travel, and `RESTORE` are described in [docs/streaming.md](docs/streaming.md). Run `notebooks/03_streaming_drivers.py`.

Silver cleansing into `silver.taxi`, `silver.drivers`, and `silver.users` is described in [docs/silver.md](docs/silver.md). Run `notebooks/04_silver_cleansing.py`.

Gold aggregations, Liquid Clustering, Z-Order, and `OPTIMIZE` are described in [docs/gold.md](docs/gold.md). Run `notebooks/05_gold_aggregations.py`.

Trip enrichment into `gold.enriched_trips` is described in [docs/enrichment.md](docs/enrichment.md). Run `notebooks/06_enrichment.py`.

The DLT replica is described in [docs/dlt.md](docs/dlt.md). Run `notebooks/07_dlt_setup.py`, then start pipeline `lakehouse_dlt` or the bundle pipeline `lakehouse_dlt_bundle` from `dlt/pipeline.py`.

Governance grants and the `SELECT` revoke demo are described in [docs/security.md](docs/security.md). Run `notebooks/08_security_governance.py`.

The workflow JSON report is described in [docs/report.md](docs/report.md). Run `notebooks/09_workflow_report.py`.

Bundle packaging and deployment are described in [docs/bundles.md](docs/bundles.md). Validate with `databricks bundle validate`, then deploy with `databricks bundle deploy -t dev`.

## Secrets

Do not commit secrets.

- Keep Databricks tokens and host URLs in the local CLI profile or a gitignored `.env`.
- Never commit `.databrickscfg`, personal access tokens, or generated credentials.

## Development

Work happens on feature branches cut from `dev`. Open a pull request into `dev`. After the block is accepted, open a release pull request from `dev` into `main`.
