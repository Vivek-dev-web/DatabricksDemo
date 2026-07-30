# Databricks notebook source
# MAGIC %md
# MAGIC ### Generate synthetic raw data
# MAGIC Lands synthetic e-commerce and IoT source files into a Unity Catalog volume,
# MAGIC standing in for upstream systems that would drop files in cloud storage ahead
# MAGIC of Auto Loader / a batch ingestion job. Dirty data (nulls, duplicates,
# MAGIC out-of-range sensor readings) is injected on purpose for Silver to clean up.

# COMMAND ----------
# MAGIC %pip install faker==25.8.0 -q

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

RAW_ROOT = f"/Volumes/{catalog}/{schema}/raw_landing"

# COMMAND ----------
import json
import random
from datetime import datetime, timedelta

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

REGIONS = ["NA", "EMEA", "APAC", "LATAM"]
CATEGORIES = ["electronics", "home", "apparel", "sports", "grocery"]
DEVICE_TYPES = ["temp_sensor", "humidity_sensor", "multi_sensor"]
LOCATIONS = ["warehouse-a", "warehouse-b", "cold-storage", "loading-dock"]


def write_json_lines(path, records):
    dbutils.fs.mkdirs(path.rsplit("/", 1)[0])
    with open(path, "w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record) + "\n")


# COMMAND ----------
# ecommerce dimensions
num_customers, num_products = 200, 50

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
write_json_lines(f"{RAW_ROOT}/ecommerce/customers/customers.json", customers)

products = [
    {
        "product_id": f"P{i:04d}",
        "name": fake.catch_phrase(),
        "category": random.choice(CATEGORIES),
        "unit_price": round(random.uniform(4.99, 499.99), 2),
    }
    for i in range(1, num_products + 1)
]
write_json_lines(f"{RAW_ROOT}/ecommerce/products/products.json", products)

# COMMAND ----------
# ecommerce order batches (simulating daily file drops, with injected dirty data)
base_day = datetime(2026, 6, 1)
num_order_batches, orders_per_batch = 5, 150

for batch in range(num_order_batches):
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
    if orders:
        orders.append(dict(orders[0]))  # duplicate order_id (upstream retry)
    write_json_lines(f"{RAW_ROOT}/ecommerce/orders/orders_batch_{batch:03d}.json", orders)

# COMMAND ----------
# iot devices
num_devices = 30
devices = [
    {
        "device_id": f"D{i:04d}",
        "device_type": random.choice(DEVICE_TYPES),
        "location": random.choice(LOCATIONS),
        "installed_date": fake.date_between(start_date="-2y", end_date="-60d").isoformat(),
    }
    for i in range(1, num_devices + 1)
]
write_json_lines(f"{RAW_ROOT}/iot/devices/devices.json", devices)

# COMMAND ----------
# iot reading batches (simulating streaming micro-batches, with injected sensor faults)
base_ts = datetime(2026, 6, 1, 0, 0, 0)
num_reading_batches, readings_per_batch = 8, 400

for batch in range(num_reading_batches):
    readings = []
    for i in range(readings_per_batch):
        event_ts = base_ts + timedelta(minutes=batch * 15, seconds=random.randint(0, 899))
        anomaly_roll = random.random()
        temperature_c = round(random.uniform(18.0, 26.0), 2)
        humidity_pct = round(random.uniform(30.0, 60.0), 2)
        battery_pct = round(random.uniform(15.0, 100.0), 1)
        if anomaly_roll < 0.02:
            temperature_c = round(random.uniform(90.0, 150.0), 2)
        elif anomaly_roll < 0.04:
            humidity_pct = round(random.uniform(-20.0, -1.0), 2)
        readings.append(
            {
                "device_id": f"D{random.randint(1, num_devices):04d}",
                "event_ts": event_ts.isoformat(),
                "temperature_c": temperature_c,
                "humidity_pct": humidity_pct,
                "battery_pct": battery_pct,
            }
        )
    write_json_lines(f"{RAW_ROOT}/iot/readings/readings_batch_{batch:03d}.json", readings)

print(f"Sample raw data generated under {RAW_ROOT}")
