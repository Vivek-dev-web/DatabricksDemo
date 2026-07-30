"""Generates synthetic raw data so the pipeline has something to ingest.

Stands in for the real-world source systems that would land files in cloud
storage (S3/ADLS/GCS) ahead of a Databricks Auto Loader or batch job:
  - ecommerce: customer/product dimension dumps + daily order file batches
  - iot: device dimension dump + streaming-style sensor reading micro-batches

Deliberately injects dirty data (nulls, duplicates, bad values, out-of-range
readings) so the Silver layer has real cleaning/validation work to do.
"""
import json
import random
from datetime import datetime, timedelta

from faker import Faker

from src.common.paths import RAW_ECOMMERCE_DIR, RAW_IOT_DIR

fake = Faker()
Faker.seed(42)
random.seed(42)

REGIONS = ["NA", "EMEA", "APAC", "LATAM"]
CATEGORIES = ["electronics", "home", "apparel", "sports", "grocery"]
DEVICE_TYPES = ["temp_sensor", "humidity_sensor", "multi_sensor"]
LOCATIONS = ["warehouse-a", "warehouse-b", "cold-storage", "loading-dock"]


def _write_json_lines(path, records):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")


def generate_ecommerce_dimensions(num_customers=200, num_products=50):
    customers = [
        {
            "customer_id": f"C{i:05d}",
            "name": fake.name(),
            "email": fake.email(),
            "region": random.choice(REGIONS),
            "signup_date": fake.date_between(start_date="-3y", end_date="-30d").isoformat(),
        }
        for i in range(1, num_customers + 1)
    ]
    products = [
        {
            "product_id": f"P{i:04d}",
            "name": fake.catch_phrase(),
            "category": random.choice(CATEGORIES),
            "unit_price": round(random.uniform(4.99, 499.99), 2),
        }
        for i in range(1, num_products + 1)
    ]
    _write_json_lines(RAW_ECOMMERCE_DIR / "customers" / "customers.json", customers)
    _write_json_lines(RAW_ECOMMERCE_DIR / "products" / "products.json", products)
    return len(customers), len(products)


def generate_ecommerce_order_batches(num_batches=5, orders_per_batch=150, num_customers=200, num_products=50):
    base_day = datetime(2026, 6, 1)
    for batch in range(num_batches):
        batch_day = base_day + timedelta(days=batch)
        orders = []
        for i in range(orders_per_batch):
            order_ts = batch_day + timedelta(seconds=random.randint(0, 86399))
            dirty_roll = random.random()
            order = {
                "order_id": f"O{batch:03d}{i:05d}",
                "customer_id": f"C{random.randint(1, num_customers):05d}",
                "product_id": f"P{random.randint(1, num_products):04d}",
                "quantity": random.randint(1, 6),
                "channel": random.choice(["web", "mobile", "store"]),
                "order_ts": order_ts.isoformat(),
            }
            if dirty_roll < 0.03:
                order["customer_id"] = None
            elif dirty_roll < 0.05:
                order["quantity"] = -order["quantity"]
            orders.append(order)
        # sprinkle a few duplicate order_ids within the batch (upstream retries)
        if orders:
            orders.append(dict(orders[0]))
        _write_json_lines(RAW_ECOMMERCE_DIR / "orders" / f"orders_batch_{batch:03d}.json", orders)
    return num_batches


def generate_iot_devices(num_devices=30):
    devices = [
        {
            "device_id": f"D{i:04d}",
            "device_type": random.choice(DEVICE_TYPES),
            "location": random.choice(LOCATIONS),
            "installed_date": fake.date_between(start_date="-2y", end_date="-60d").isoformat(),
        }
        for i in range(1, num_devices + 1)
    ]
    _write_json_lines(RAW_IOT_DIR / "devices" / "devices.json", devices)
    return len(devices)


def generate_iot_reading_batches(num_batches=8, readings_per_batch=400, num_devices=30):
    base_ts = datetime(2026, 6, 1, 0, 0, 0)
    for batch in range(num_batches):
        readings = []
        for i in range(readings_per_batch):
            event_ts = base_ts + timedelta(minutes=batch * 15, seconds=random.randint(0, 899))
            anomaly_roll = random.random()
            temperature_c = round(random.uniform(18.0, 26.0), 2)
            humidity_pct = round(random.uniform(30.0, 60.0), 2)
            battery_pct = round(random.uniform(15.0, 100.0), 1)
            if anomaly_roll < 0.02:
                temperature_c = round(random.uniform(90.0, 150.0), 2)  # sensor fault
            elif anomaly_roll < 0.04:
                humidity_pct = round(random.uniform(-20.0, -1.0), 2)  # sensor fault
            readings.append(
                {
                    "device_id": f"D{random.randint(1, num_devices):04d}",
                    "event_ts": event_ts.isoformat(),
                    "temperature_c": temperature_c,
                    "humidity_pct": humidity_pct,
                    "battery_pct": battery_pct,
                }
            )
        _write_json_lines(RAW_IOT_DIR / "readings" / f"readings_batch_{batch:03d}.json", readings)
    return num_batches


def generate_all():
    num_customers, num_products = generate_ecommerce_dimensions()
    generate_ecommerce_order_batches(num_customers=num_customers, num_products=num_products)
    num_devices = generate_iot_devices()
    generate_iot_reading_batches(num_devices=num_devices)


if __name__ == "__main__":
    generate_all()
    print(f"Sample raw data generated under {RAW_ECOMMERCE_DIR.parent}")
