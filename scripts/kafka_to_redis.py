import os
import json
from kafka import KafkaConsumer
import redis
from datetime import datetime, timedelta

from dotenv import load_dotenv
load_dotenv() 

KAFKA_TOPIC = "enriched-engagement"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

REDIS_ENGAGEMENT_ZSET_KEY = "engagement_by_content"
WINDOW_DURATION = timedelta(minutes=10)

def parse_event_ts(ts_str):
    return datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S.%f")

def main():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="redis-writer-group"
    )

    print(f"Listening to Kafka topic '{KAFKA_TOPIC}' on {KAFKA_BOOTSTRAP_SERVERS}...")

    for message in consumer:
        value = message.value
        if not value:
            continue

        if not all(k in value for k in ("content_id", "event_ts", "engagement_seconds")):
            print("Skipping message missing required fields:", value)
            continue

        content_id = value["content_id"]
        event_ts = parse_event_ts(value["event_ts"])
        engagement = value.get("engagement_seconds") or 0
        event_epoch = event_ts.timestamp()

        member = json.dumps({"event_ts": value["event_ts"], "engagement_seconds": engagement})

        zset_key = f"engagement_events:{content_id}"
        r.zadd(zset_key, {member: event_epoch})

        cutoff = (datetime.utcnow() - WINDOW_DURATION).timestamp()
        r.zremrangebyscore(zset_key, 0, cutoff)

        recent_events = r.zrangebyscore(zset_key, cutoff, float('inf'))
        total_engagement = sum(json.loads(e)["engagement_seconds"] for e in recent_events)

        r.zadd(REDIS_ENGAGEMENT_ZSET_KEY, {content_id: total_engagement})

        print(f"Content {content_id} engagement updated: {total_engagement:.2f} seconds")

if __name__ == "__main__":
    main()
