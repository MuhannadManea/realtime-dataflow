import os
import json
from kafka import KafkaConsumer
from google.cloud import bigquery

from dotenv import load_dotenv
load_dotenv() 


os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/keys/credentials.json"
KAFKA_TOPIC = "enriched-engagement"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
BQ_PROJECT = os.getenv("BQ_PROJECT")
print(f"project {BQ_PROJECT}")
BQ_DATASET = os.getenv("BQ_DATASET", "db")
BQ_TABLE = os.getenv("BQ_TABLE", "enriched_engagement")

def main():
    client = bigquery.Client(project=BQ_PROJECT)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="bigquery-writer-group"
    )

    print(f"[Kafka → BigQuery] Subscribing to topic '{KAFKA_TOPIC}' on {KAFKA_BOOTSTRAP_SERVERS}...")

    for message in consumer:
        value = message.value
        if value is None:
            print(f"Received tombstone record with key: {message.key}")
            continue

        # Validate required fields
        REQUIRED_FIELDS = [
            "id", "user_id"
        ]
        if not all(field in value and value[field] is not None for field in REQUIRED_FIELDS):
            print(" Skipped: missing required fields:", value)
            continue

        row = {
            "id": value["id"],
            "content_id": value["content_id"],
            "user_id": value["user_id"],
            "event_type": value["event_type"],
            "event_ts": value["event_ts"],
            "duration_ms": value.get("duration_ms"),
            "device": value["device"],
            "content_type": value["content_type"],
            "length_seconds": value["length_seconds"],
            "engagement_seconds": value.get("engagement_seconds"),
            "engagement_pct": value.get("engagement_pct")
        }

        table_id = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"

        errors = client.insert_rows_json(table_id, [row])
        if errors:
            print("Failed to insert row:", errors)
        else:
            print(f"Inserted row into BigQuery: {row}")

if __name__ == "__main__":
    main()