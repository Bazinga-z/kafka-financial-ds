import json
import os
import time
import logging
import psycopg2
from confluent_kafka import Consumer, KafkaError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [FRAUD] [%(levelname)s] %(message)s")
logger = logging.getLogger("fraud")

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-0.kafka-headless:9092,kafka-1.kafka-headless:9092,kafka-2.kafka-headless:9092",
)
TOPIC = os.getenv("KAFKA_TOPIC", "financial-transactions")
GROUP_ID = os.getenv("CONSUMER_GROUP", "fraud-group")
FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "10000"))

DB_HOST = os.getenv("DB_HOST", "postgres-service")
DB_NAME = os.getenv("DB_NAME", "finance_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres123")

def get_db_connection():
    while True:
        try:
            conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASS)
            return conn
        except Exception as e:
            logger.warning(f"Waiting for PostgreSQL... {e}")
            time.sleep(3)

def init_db(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS fraud_alerts (
                event_id VARCHAR(128) PRIMARY KEY,
                account_id VARCHAR(64) NOT NULL,
                amount NUMERIC(15, 2) NOT NULL,
                reason VARCHAR(255),
                detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        conn.commit()

def main():
    conn = get_db_connection()
    init_db(conn)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    logger.info(f"Fraud service listening on {TOPIC} (threshold={FRAUD_THRESHOLD})")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(msg.error())
                continue
            try:
                data = json.loads(msg.value().decode("utf-8"))
                amount = float(data.get("amount", 0))
                if amount >= FRAUD_THRESHOLD:
                    with conn.cursor() as cur:
                        cur.execute("""
                            INSERT INTO fraud_alerts (event_id, account_id, amount, reason)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT (event_id) DO NOTHING;
                        """, (data["event_id"], data["account_id"], amount, f"High value >= {FRAUD_THRESHOLD}"))
                        conn.commit()
                    logger.warning(f"[FRAUD ALERT] event_id={data['event_id']} account={data['account_id']} amount={amount}")
                else:
                    logger.info(f"[CLEAN] event_id={data['event_id']} amount={amount}")
                consumer.commit(msg)
            except Exception as e:
                logger.error(f"Skipping invalid message in fraud service (handled by analytics DLQ): {e}")
                consumer.commit(msg)
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    main()
