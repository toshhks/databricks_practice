"""Mock driver records for the bronze streaming demo."""

from __future__ import annotations

import random
from datetime import datetime, timezone


DRIVER_ID_POOL = 40


def generate_driver_rows(count: int, include_phone: bool = False, seed: int | None = None) -> list[dict]:
    """Return driver rows, including invalid values and repeated driver_id values."""
    rng = random.Random(seed)
    faker = None
    try:
        from faker import Faker

        faker = Faker()
        if seed is not None:
            Faker.seed(seed)
            faker.seed_instance(seed)
    except ImportError:
        faker = None

    rows: list[dict] = []
    for index in range(count):
        driver_id = rng.randint(1, DRIVER_ID_POOL)
        quality_bucket = index % 10
        if quality_bucket == 0:
            experience = 0
            rating = round(rng.uniform(1.0, 5.0), 2)
        elif quality_bucket == 1:
            experience = rng.randint(1, 15)
            rating = round(rng.choice([0.4, 5.7, 6.0]), 2)
        else:
            experience = rng.randint(1, 15)
            rating = round(rng.uniform(1.0, 5.0), 2)

        if faker is not None:
            name = faker.name()
            car_number = faker.bothify(text="??-####").upper()
            phone = faker.phone_number()
        else:
            name = f"Driver {driver_id}"
            car_number = f"AB-{1000 + driver_id}"
            phone = f"+1000000{driver_id:04d}"

        row = {
            "driver_id": driver_id,
            "name": name,
            "car_number": car_number,
            "experience": experience,
            "rating": rating,
            "timestamp": datetime.now(timezone.utc).replace(tzinfo=None),
        }
        if include_phone:
            row["phone"] = phone
        rows.append(row)
    return rows
