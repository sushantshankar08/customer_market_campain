"""
Data Generator
==============
Generates synthetic customer profiles (CSV) and transaction data (JSON seed
used by the mock REST API).

Assumptions:
- ~5% of customer records intentionally have missing age or income to test
  imputation logic.
- ~2% of records are duplicated to test deduplication logic.
- Stores are a fixed catalogue of 10 fictional retailers.
"""

import csv
import json
import os
import random
from datetime import datetime, timedelta

from faker import Faker

from logs.logger import get_logger

fake = Faker()
log = get_logger(__name__)

STORES = [
    "TechZone", "FashionHub", "HomeNest", "GroceryMart",
    "SportsPro", "BookWorld", "LuxuryBay", "KidsCorner",
    "AutoParts", "BeautyBox",
]

GENDERS = ["Male", "Female", "Non-binary", "Prefer not to say"]


def generate_customers(n: int, output_path: str, seed: int = 42) -> list[dict]:
    """Generate n customer profiles and write to CSV."""
    random.seed(seed)
    Faker.seed(seed)

    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    customers = []
    mobiles_seen = set()

    for _ in range(n):
        # Unique mobile number used as primary key
        while True:
            mobile = fake.numerify("9#########")
            if mobile not in mobiles_seen:
                mobiles_seen.add(mobile)
                break

        age = random.randint(18, 75) if random.random() > 0.05 else None  # 5% missing
        income = (
            round(random.uniform(15000, 250000), 2)
            if random.random() > 0.05
            else None
        )

        customers.append(
            {
                "mobile": mobile,
                "name": fake.name(),
                "age": age,
                "income": income,
                "gender": random.choice(GENDERS),
                "email": fake.email(),
                "city": fake.city(),
                "signup_date": fake.date_between(start_date="-5y", end_date="today").isoformat(),
            }
        )

    # Inject ~2% duplicates
    n_dupes = max(1, int(n * 0.02))
    dupes = random.sample(customers, n_dupes)
    customers.extend(dupes)
    random.shuffle(customers)

    fieldnames = ["mobile", "name", "age", "income", "gender", "email", "city", "signup_date"]
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(customers)

    log.info("Generated %d customer records (incl. %d dupes) → %s", len(customers), n_dupes, output_path)
    return customers


def generate_transactions(
    customers: list[dict],
    output_path: str,
    min_tx: int = 1,
    max_tx: int = 20,
    date_start: str = "2023-01-01",
    date_end: str = "2024-12-31",
    seed: int = 42,
) -> list[dict]:
    """Generate purchase history for each unique customer and write to JSON."""
    random.seed(seed)

    start_dt = datetime.strptime(date_start, "%Y-%m-%d")
    end_dt = datetime.strptime(date_end, "%Y-%m-%d")
    delta_days = (end_dt - start_dt).days

    # Only use unique mobiles (deduplicate for tx generation)
    seen = set()
    unique_customers = []
    for c in customers:
        if c["mobile"] not in seen:
            seen.add(c["mobile"])
            unique_customers.append(c)

    transactions = []
    for customer in unique_customers:
        n_tx = random.randint(min_tx, max_tx)
        for _ in range(n_tx):
            tx_date = start_dt + timedelta(days=random.randint(0, delta_days))
            transactions.append(
                {
                    "mobile": customer["mobile"],
                    "date": tx_date.strftime("%Y-%m-%d"),
                    "amount": round(random.uniform(5.0, 2000.0), 2),
                    "store": random.choice(STORES),
                }
            )

    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)
    with open(output_path, "w") as f:
        json.dump(transactions, f, indent=2)

    log.info("Generated %d transactions → %s", len(transactions), output_path)
    return transactions


def main():
    """CLI entry point: ecom-generate"""
    import json as _json

    config_path = "config/pipeline_config.json"
    with open(config_path) as f:
        cfg = _json.load(f)

    dg_cfg = cfg["data_generation"]
    customers = generate_customers(
        n=dg_cfg["num_customers"],
        output_path=dg_cfg["customer_file"],
    )
    generate_transactions(
        customers=customers,
        output_path="data/transactions_seed.json",
        min_tx=dg_cfg["num_transactions_per_customer_min"],
        max_tx=dg_cfg["num_transactions_per_customer_max"],
        date_start=dg_cfg["date_range_start"],
        date_end=dg_cfg["date_range_end"],
    )
    log.info("Data generation complete.")


if __name__ == "__main__":
    main()