import json
import random
import time
import uuid
import os
from datetime import datetime

products = [
    {"product": "Laptop", "price": 55000},
    {"product": "Mobile", "price": 20000},
    {"product": "Headphones", "price": 2000},
    {"product": "Keyboard", "price": 1500},
    {"product": "Mouse", "price": 800}
]

def generate_order():

    product = random.choice(products)

    order = {
        "event_id": str(uuid.uuid4()),
        "order_id": str(uuid.uuid4()),
        "customer_id": random.randint(1000, 9999),
        "product": product["product"],
        "quantity": random.randint(1, 5),
        "price": product["price"],
        "payment_status": random.choice(
            ["SUCCESS", "FAILED", "PENDING"]
        ),
        "event_time": datetime.now().isoformat()
    }

    return order


if __name__ == "__main__":

    print("Starting E-Commerce Order Generator...")

    with open("orders.json", "a") as file:

        try:
            while True:
                order = generate_order()

                file.write(json.dumps(order) + "\n")
                file.flush()

                print("New Order Saved:", order["order_id"])

                time.sleep(2)

        except KeyboardInterrupt:
            print("\nOrder generation stopped!")