import json
import time
import uuid
import random
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

ORDER_STATUSES = ["PENDING", "PAID", "SHIPPED", "CANCELLED"]
REGIONS = {
    "APAC": ["Bangalore", "Hyderabad", "Chennai","Mumbai"],
    "EMEA": ["London", "Berlin","Mexico"],
    "NA": ["New York", "San Francisco","Italy"]
}

orders = {}  # order_id -> version


def send_event(order_id, event_type, status, amount, version):
    region = random.choice(list(REGIONS.keys()))
    city = random.choice(REGIONS[region])

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_ts": datetime.utcnow().isoformat(),

        "order_id": order_id,
        "customer_id": fake.bothify("C###"),
        "customer_city": city,
        "region": region,
        "merchant_id": fake.bothify("M##"),

        "order_status": status,
        "order_amount": amount,
        "event_version": version
    }

    producer.send("order-events", event)
    print("Sent:", event)


while True:
    if not orders or random.random() < 0.65:
        order_id = fake.bothify("ORD#####")
        orders[order_id] = 1

        send_event(
            order_id,
            "CREATED",
            "PENDING",
            random.randint(500, 5000),
            1
        )
    else:
        order_id = random.choice(list(orders.keys()))
        orders[order_id] += 1
        version = orders[order_id]

        if random.random() < 0.2:
            send_event(order_id, "CANCELLED", "CANCELLED", 0, version)
        else:
            send_event(
                order_id,
                "UPDATED",
                random.choice(["PAID", "SHIPPED"]),
                random.randint(500, 5000),
                version
            )

    time.sleep(3)
