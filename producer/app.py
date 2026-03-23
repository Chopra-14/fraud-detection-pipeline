from confluent_kafka.avro import AvroProducer
import time
import random

# -------------------------------
# Avro Schema (Transaction Event)
# -------------------------------
value_schema_str = """
{
  "type": "record",
  "name": "TransactionEvent",
  "namespace": "com.fraud.detection",
  "fields": [
    {"name": "card_id", "type": "string"},
    {"name": "merchant_id", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "timestamp", "type": "long"},
    {"name": "country_code", "type": "string"}
  ]
}
"""

# -------------------------------
# Kafka + Schema Registry Config
# -------------------------------
avroProducer = AvroProducer({
    'bootstrap.servers': 'localhost:9092',   # IMPORTANT (local run)
    'schema.registry.url': 'http://localhost:8081'
},
default_value_schema=value_schema_str)


# -------------------------------
# Seed Known Fraudsters
# -------------------------------
def seed_fraudsters():
    print("Seeding fraudsters...")

    fraud_cards = ["card_1", "card_2"]

    for card in fraud_cards:
        avroProducer.produce(
            topic='known-fraudsters',
            value={
                "card_id": card,
                "merchant_id": "fraud",
                "amount": 0.0,
                "timestamp": int(time.time()*1000),
                "country_code": "IN"
            }
        )

        print(f"✅ Seeded fraudster: {card}")

    avroProducer.flush()


# -------------------------------
# Send Transaction Data
# -------------------------------
def send_transactions():
    print("Sending transactions...")

    for i in range(50):
        data = {
            "card_id": f"card_{random.randint(1,5)}",
            "merchant_id": f"merchant_{random.randint(1,5)}",
            "amount": round(random.uniform(100, 1000), 2),
            "timestamp": int(time.time()*1000),
            "country_code": "IN"
        }

        avroProducer.produce(
            topic='raw-transactions',
            value=data
        )

        print(f"📤 Sent: {data}")

        time.sleep(1)

    avroProducer.flush()
    print("✅ All transactions sent!")


# -------------------------------
# MAIN
# -------------------------------
if __name__ == "__main__":
    seed_fraudsters()
    send_transactions()