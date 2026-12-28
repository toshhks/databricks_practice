#!/usr/bin/env python3
"""Generate local taxi_trips.parquet and users.avro mock source files."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse.config import TAXI_FILE_NAME, USERS_FILE_NAME
from lakehouse.mock_sources import generate_taxi_rows, generate_user_rows


def write_taxi_parquet(path: Path, rows: list[dict]) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pylist(rows)
    pq.write_table(table, path)


def write_users_avro(path: Path, rows: list[dict]) -> None:
    from fastavro import writer

    schema = {
        "type": "record",
        "name": "User",
        "fields": [
            {"name": "user_id", "type": "int"},
            {"name": "name", "type": ["null", "string"]},
            {"name": "email", "type": "string"},
            {"name": "signup_ts", "type": "string"},
        ],
    }
    with path.open("wb") as handle:
        writer(handle, schema, rows)


def main() -> None:
    output_dir = ROOT / "data" / "generated"
    output_dir.mkdir(parents=True, exist_ok=True)

    taxi_path = output_dir / TAXI_FILE_NAME
    users_path = output_dir / USERS_FILE_NAME

    taxi_rows = generate_taxi_rows()
    user_rows = generate_user_rows()
    write_taxi_parquet(taxi_path, taxi_rows)
    write_users_avro(users_path, user_rows)

    print(f"Wrote {len(taxi_rows)} taxi rows to {taxi_path}")
    print(f"Wrote {len(user_rows)} user rows to {users_path}")


if __name__ == "__main__":
    main()
