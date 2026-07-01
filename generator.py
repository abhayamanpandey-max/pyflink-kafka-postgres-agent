import json
import os
import random
import time
from datetime import datetime
from threading import Thread

import psycopg2
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic

KAFKA_BOOTSTRAP_SERVERS = ["kafka:29092"]
RAW_TOPIC   = "user_activity_raw"
CLEAN_TOPIC = "user_activity_clean"

# PostgreSQL config (matches docker-compose environment)
PG_HOST = os.getenv("POSTGRES_HOST",     "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("POSTGRES_DB",       "activity_db")
PG_USER = os.getenv("POSTGRES_USER",     "postgres")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "postgrespassword")

# Mock lists for generating data
USER_IDS   = ["user_101", "user_102", "user_103", "user_104", "user_105", "", None]
ACTIVITIES = [" click ", " purchase ", " login ", " view_cart ", " logout ", "", None]
IPS        = ["192.168.1.15", "10.0.0.4", "172.16.2.210", "8.8.8.8", "invalid_ip"]
PAGES      = ["/home", "/products", "/checkout", "/cart", "/login"]


def setup_postgres():
    """Connect to PostgreSQL and create the cleaned_activity table if it does not exist."""
    print("[Setup] Connecting to PostgreSQL...")
    for attempt in range(20):
        try:
            conn = psycopg2.connect(
                host=PG_HOST, port=PG_PORT,
                dbname=PG_DB, user=PG_USER, password=PG_PASS
            )
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute("""
                CREATE TABLE IF NOT EXISTS cleaned_activity (
                    id                   SERIAL PRIMARY KEY,
                    user_id              VARCHAR(255),
                    activity_type        VARCHAR(255),
                    activity_timestamp   VARCHAR(255),
                    ip_address           VARCHAR(255),
                    processed_timestamp  TIMESTAMP
                );
            """)
            cur.close()
            conn.close()
            print("[Setup] ✅ PostgreSQL table 'cleaned_activity' is ready.")
            return True
        except Exception as e:
            print(f"[Setup] Attempt {attempt+1}/20: PostgreSQL not ready ({e}). Retrying in 2s...")
            time.sleep(2)

    print("[Setup] ❌ Could not connect to PostgreSQL after 20 attempts.")
    return False


def setup_topics():
    """Create Kafka topics if they don't already exist."""
    print("[Setup] Connecting to Kafka Admin client...")
    for attempt in range(15):
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id='setup-client'
            )
            break
        except Exception as e:
            print(f"[Setup] Attempt {attempt+1}/15: Kafka not ready. Retrying in 2s...")
            time.sleep(2)
    else:
        print("[Setup] Could not connect to Kafka. Exiting.")
        return False

    existing_topics = admin_client.list_topics()
    new_topics = []
    if RAW_TOPIC not in existing_topics:
        new_topics.append(NewTopic(name=RAW_TOPIC,   num_partitions=1, replication_factor=1))
    if CLEAN_TOPIC not in existing_topics:
        new_topics.append(NewTopic(name=CLEAN_TOPIC, num_partitions=1, replication_factor=1))

    if new_topics:
        try:
            admin_client.create_topics(new_topics=new_topics, validate_only=False)
            print(f"[Setup] Created topics: {[t.name for t in new_topics]}")
        except Exception as e:
            print(f"[Setup] Error creating topics: {e}")
    else:
        print("[Setup] Topics already exist.")

    admin_client.close()
    return True


def start_consumer():
    """Consume messages from the cleaned Kafka topic and print them."""
    print("[Consumer] Initializing Kafka Consumer...")
    time.sleep(5)
    for attempt in range(10):
        try:
            consumer = KafkaConsumer(
                CLEAN_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='verifier-group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            break
        except Exception as e:
            print(f"[Consumer] Attempt {attempt+1}/10: Failed. Retrying in 2s...")
            time.sleep(2)
    else:
        print("[Consumer] Failed to create consumer after 10 attempts. Exiting.")
        return

    print("[Consumer] Consumer thread is active and listening for cleaned records...")
    for message in consumer:
        val = message.value
        print(f"\n✨ [Consumer] RECEIVED CLEAN RECORD:")
        print(f"   |-- User ID:     {val.get('user_id')}")
        print(f"   |-- Activity:    {val.get('activity_type')}")
        print(f"   |-- Original TS: {val.get('activity_timestamp')}")
        print(f"   |-- IP Address:  {val.get('ip_address')}")
        print(f"   |-- Cleaned TS:  {val.get('processed_timestamp')}")
        print(f"   +---------------------------------------")


def start_producer():
    """Generate random user activity records and publish them to the raw Kafka topic."""
    print("[Producer] Initializing Kafka Producer...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except Exception as e:
        print(f"[Producer] Failed to create producer: {e}")
        return

    print("[Producer] Starting message generation loop...")
    while True:
        user_id  = random.choice(USER_IDS)
        activity = random.choice(ACTIVITIES)
        ip       = random.choice(IPS)
        page     = random.choice(PAGES)

        raw_record = {
            "user_id":       user_id,
            "activity_type": activity,
            "timestamp":     datetime.utcnow().isoformat() + "Z",
            "ip_address":    ip,
            "details":       json.dumps({"page": page, "session": f"sess_{random.randint(1000, 9999)}"})
        }

        is_valid = bool(user_id and user_id.strip()) and bool(activity and activity.strip())
        status_str = "VALID (should pass)" if is_valid else "INVALID (should be filtered)"
        print(f"📤 [Producer] Sending record -> Status: {status_str}")
        print(f"   Content: user_id='{user_id}', activity='{activity}', ip='{ip}'")

        try:
            producer.send(RAW_TOPIC, value=raw_record)
            producer.flush()
        except Exception as e:
            print(f"[Producer] Error sending record: {e}")

        time.sleep(3)


def main():
    # 1. Initialize PostgreSQL table
    if not setup_postgres():
        return

    # 2. Initialize Kafka topics
    if not setup_topics():
        return

    # 3. Start consumer thread (reads cleaned records from Kafka)
    consumer_thread = Thread(target=start_consumer, daemon=True)
    consumer_thread.start()

    # 4. Start producer loop (main thread)
    start_producer()


if __name__ == '__main__':
    main()
