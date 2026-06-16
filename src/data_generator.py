import json
import os
import random
import time
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

INPUT_PATH = "data/input"

os.makedirs(INPUT_PATH, exist_ok=True)


def create_transaction(transaction_id=None, late_minutes=0, invalid=False):
    event_time = datetime.now() - timedelta(minutes=late_minutes)

    if invalid:
        return {
            "transaction_id": None,
            "customer_id": fake.bothify(text="CUST###"),
            "event_time": event_time.isoformat(),
            "amount": -100.00,
            "merchant": fake.company(),
            "location": fake.state_abbr(),
            "payment_method": random.choice(["card", "bank_transfer", "wallet"]),
            "source_system": random.choice(["mobile_app", "web_app", "pos"]),
            "ingestion_time": datetime.now().isoformat()
        }

    return {
        "transaction_id": transaction_id or fake.bothify(text="TXN########"),
        "customer_id": fake.bothify(text="CUST###"),
        "event_time": event_time.isoformat(),
        "amount": round(random.uniform(5.0, 2500.0), 2),
        "merchant": random.choice(["Amazon", "Walmart", "Target", "Costco", "BestBuy"]),
        "location": random.choice(["TX", "CA", "NY", "FL", "IL"]),
        "payment_method": random.choice(["card", "bank_transfer", "wallet"]),
        "source_system": random.choice(["mobile_app", "web_app", "pos"]),
        "ingestion_time": datetime.now().isoformat()
    }


def write_batch(batch_id, records):
    file_path = os.path.join(INPUT_PATH, f"transactions_batch_{batch_id}.json")

    with open(file_path, "w") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")

    print(f"Created file: {file_path} with {len(records)} records")


def main():
    batch_id = 1

    while batch_id <= 10:
        records = []

        # normal records
        for _ in range(8):
            records.append(create_transaction())

        # duplicate records
        duplicate_id = fake.bothify(text="TXN_DUP_###")
        records.append(create_transaction(transaction_id=duplicate_id))
        records.append(create_transaction(transaction_id=duplicate_id))

        # late record within watermark window
        records.append(create_transaction(late_minutes=5))

        # very late record
        records.append(create_transaction(late_minutes=30))

        # invalid record
        records.append(create_transaction(invalid=True))

        random.shuffle(records)

        write_batch(batch_id, records)

        batch_id += 1
        time.sleep(5)


if __name__ == "__main__":
    main()