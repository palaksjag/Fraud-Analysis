from kafka import KafkaProducer
from faker import Faker
import json
import random
import time

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:

    # 95% NORMAL transactions
    if random.random() < 0.95:
        amount = round(random.uniform(10, 3000), 2)

    # 5% HIGH-RISK transactions
    else:
        amount = round(random.uniform(6000, 12000), 2)

    transaction = {
        "transaction_id": random.randint(100000,999999),
        "user_id": random.randint(1,100),
        "amount": amount,
        "merchant": fake.company(),
        "location": fake.city(),
        "device": random.choice(["mobile","desktop"]),
        "timestamp": fake.iso8601()
    }

    producer.send("transactions", transaction)

    print(transaction)

    time.sleep(1)