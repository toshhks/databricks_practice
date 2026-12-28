"""Deterministic mock taxi and user records for the landing volume."""

from __future__ import annotations

import random
from datetime import datetime, timedelta


SEED = 42
TAXI_VALID_ROWS = 160
TAXI_ZERO_PASSENGERS = 10
TAXI_ZERO_DISTANCE = 10
TAXI_ZERO_FARE = 10
TAXI_DUPLICATE_ROWS = 10

USER_VALID_ROWS = 60
USER_NULL_NAME_ROWS = 10
USER_DUPLICATE_ROWS = 10


def generate_taxi_rows(seed: int = SEED) -> list[dict]:
    """Return taxi trips, including invalid rows and duplicates for silver filters."""
    rng = random.Random(seed)
    start = datetime(2024, 1, 1, 8, 0, 0)
    rows: list[dict] = []

    def make_row(trip_id: int, passenger_count: int, trip_distance: float, fare_amount: float) -> dict:
        pickup = start + timedelta(minutes=trip_id * 7)
        dropoff = pickup + timedelta(minutes=rng.randint(8, 45))
        return {
            "trip_id": trip_id,
            "passenger_count": passenger_count,
            "trip_distance": trip_distance,
            "fare_amount": fare_amount,
            "payment_type": rng.choice([1, 2, 3, 4]),
            "PULocationID": rng.randint(1, 25),
            "tpep_pickup_datetime": pickup.isoformat(sep=" "),
            "tpep_dropoff_datetime": dropoff.isoformat(sep=" "),
        }

    trip_id = 1
    for _ in range(TAXI_VALID_ROWS):
        rows.append(
            make_row(
                trip_id,
                passenger_count=rng.randint(1, 4),
                trip_distance=round(rng.uniform(0.6, 18.0), 2),
                fare_amount=round(rng.uniform(5.0, 65.0), 2),
            )
        )
        trip_id += 1

    for _ in range(TAXI_ZERO_PASSENGERS):
        rows.append(
            make_row(
                trip_id,
                passenger_count=0,
                trip_distance=round(rng.uniform(0.6, 8.0), 2),
                fare_amount=round(rng.uniform(5.0, 30.0), 2),
            )
        )
        trip_id += 1

    for _ in range(TAXI_ZERO_DISTANCE):
        rows.append(
            make_row(
                trip_id,
                passenger_count=rng.randint(1, 3),
                trip_distance=0.0,
                fare_amount=round(rng.uniform(5.0, 30.0), 2),
            )
        )
        trip_id += 1

    for _ in range(TAXI_ZERO_FARE):
        rows.append(
            make_row(
                trip_id,
                passenger_count=rng.randint(1, 3),
                trip_distance=round(rng.uniform(0.6, 8.0), 2),
                fare_amount=0.0,
            )
        )
        trip_id += 1

    for source in rows[:TAXI_DUPLICATE_ROWS]:
        duplicate = dict(source)
        rows.append(duplicate)

    return rows


def generate_user_rows(seed: int = SEED) -> list[dict]:
    """Return users, including null names and duplicate user_id values."""
    rng = random.Random(seed + 1)
    start = datetime(2023, 1, 1, 9, 0, 0)
    rows: list[dict] = []

    def make_row(user_id: int, name: str | None) -> dict:
        signup = start + timedelta(days=user_id, hours=rng.randint(0, 12))
        local_part = f"user{user_id}"
        return {
            "user_id": user_id,
            "name": name,
            "email": f"{local_part}@example.com",
            "signup_ts": signup.isoformat(sep=" "),
        }

    user_id = 1
    for _ in range(USER_VALID_ROWS):
        rows.append(make_row(user_id, name=f"User {user_id}"))
        user_id += 1

    for _ in range(USER_NULL_NAME_ROWS):
        rows.append(make_row(user_id, name=None))
        user_id += 1

    for source in rows[:USER_DUPLICATE_ROWS]:
        rows.append(dict(source))

    return rows
