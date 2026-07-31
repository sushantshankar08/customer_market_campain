from fastapi import FastAPI
from faker import Faker
import random
import os
from datetime import datetime, timedelta
import json
from flask import Flask, jsonify, request
# from logs.logger import get_logger

import threading

app = FastAPI()

fake = Faker()

#log = get_logger(__name__)
#app = Flask(__name__)

_transactions: list[dict] = []
_lock = threading.Lock()


stores = [
    "Amazon",
    "Walmart",
    "Target",
    "Costco",
    "BestBuy"
]

# def load_seed(path: str = "data/transactions_seed.json") -> None:
#     global _transactions
#     if not os.path.exists(path):
#         log.warning("Seed file not found: %s — API will return empty data.", path)
#         _transactions = []
#         return
#     with open(path) as f:
#         _transactions = json.load(f)
#     log.info("Loaded %d transactions from seed file.", len(_transactions))

@app.get("/api/health")
def health():
    return {"status": "ok", "total_records": len(_transactions)}


@app.get("/purchases")
def get_purchases():

    data = []

    for _ in range(100):

        purchase = {
            "mobile": str(random.randint(9000000000, 9999999999)),
            "date": (
                datetime.now() -
                timedelta(days=random.randint(1, 365))
            ).strftime("%Y-%m-%d"),
            "amount": round(random.uniform(100, 5000), 2),
            "store": random.choice(stores)
        }

        data.append(purchase)

    return data