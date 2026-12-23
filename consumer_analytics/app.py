import json
import os
import time
import logging
import psycopg2
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ANALYTICS] [%(levelname)s] %(message)s")
logger = logging.getLogger("analytics")

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-0.kafka-headless:9092,kafka-1.kafka-headless:9092,kafka-2.kafka-headless:9092",
)
TOPIC = os.getenv("KAFKA_TOPIC", "financial-transactions")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "financial-transactions-dlq")
GROUP_ID = os.getenv("CONSUMER_GROUP", "analytics-group")

DB_HOST = os.getenv("DB_HOST", "postgres-service")
DB_NAME = os.getenv("DB_NAME", "finance_db")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres123")

def get_db_connection():
    while True:
        try:
            conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASS)
            conn.autocommit = False
            return conn
        except Exception as e:
            logger.warning(f"Waiting for PostgreSQL... {e}")
            time.sleep(3)

def init_db(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id VARCHAR(128) PRIMARY KEY,
                account_id VARCHAR(64) NOT NULL,
                event_type VARCHAR(32) NOT NULL,
                amount NUMERIC(15, 2) NOT NULL,
                partition_id INT,
                kafka_offset BIGINT,
                event_ts DOUBLE PRECISION,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS account_balances (
                account_id VARCHAR(64) PRIMARY KEY,
                balance NUMERIC(15, 2) DEFAULT 0.00,
                tx_count INT DEFAULT 0,
                last_event_ts DOUBLE PRECISION DEFAULT 0
            );
        """)
        conn.commit()
    logger.info("Database tables initialized.")

def send_to_dlq(dlq_producer, raw_key, raw_value, reason):
    payload = {
        "original_key": raw_key.decode("utf-8", errors="replace") if raw_key else None,
        "original_value": raw_value.decode("utf-8", errors="replace") if raw_value else None,
        "error_reason": str(reason),
        "failed_at": time.time(),
        "consumer_group": GROUP_ID,
    }
    dlq_producer.produce(DLQ_TOPIC, key=raw_key, value=json.dumps(payload).encode("utf-8"))
    dlq_producer.flush()
    logger.warning(f"Sent message to DLQ ({DLQ_TOPIC}): {reason}")

def process_message(conn, msg):
    raw_value = msg.value()
    data = json.loads(raw_value.decode("utf-8"))

    required = ["event_id", "account_id", "event_type", "amount", "timestamp"]
    if not all(k in data for k in required):
        raise ValueError(f"Missing required fields in event: {data}")
    if data["amount"] < 0:
        raise ValueError(f"Negative amount not allowed: {data['amount']}")

    event_id = data["event_id"]
    account_id = data["account_id"]
    event_type = data["event_type"]
    amount = float(data["amount"])
    event_ts = float(data["timestamp"])

    delta = amount if event_type == "DEPOSIT" else -amount

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO processed_events (event_id, account_id, event_type, amount, partition_id, kafka_offset, event_ts)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id;
        """, (event_id, account_id, event_type, amount, msg.partition(), msg.offset(), event_ts))

        inserted = cur.fetchone()
        if not inserted:
            logger.info(f"[DUPLICATE IGNORED] event_id={event_id} partition={msg.partition()} offset={msg.offset()}")
            conn.commit()
            return

        cur.execute("""
            INSERT INTO account_balances (account_id, balance, tx_count, last_event_ts)
            VALUES (%s, %s, 1, %s)
            ON CONFLICT (account_id) DO UPDATE SET
                balance = account_balances.balance + EXCLUDED.balance,
                tx_count = account_balances.tx_count + 1,
                last_event_ts = GREATEST(account_balances.last_event_ts, EXCLUDED.last_event_ts);
        """, (account_id, delta, event_ts))
        conn.commit()
        logger.info(f"[PROCESSED] event_id={event_id} account={account_id} delta={delta} partition={msg.partition()} offset={msg.offset()}")

def main():
    conn = get_db_connection()
    init_db(conn)

    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, "acks": "all"})

    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC])
    logger.info(f"Subscribed to {TOPIC} in group {GROUP_ID}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Kafka error: {msg.error()}")
                continue

            max_retries = 3
            for attempt in range(1, max_retries + 1):
                try:
                    process_message(conn, msg)
                    consumer.commit(msg)
                    break
                except (json.JSONDecodeError, ValueError) as e:
                    send_to_dlq(dlq_producer, msg.key(), msg.value(), e)
                    consumer.commit(msg)
                    break
                except Exception as e:
                    conn.rollback()
                    logger.error(f"Attempt {attempt}/{max_retries} failed for offset={msg.offset()}: {e}")
                    if attempt == max_retries:
                        send_to_dlq(dlq_producer, msg.key(), msg.value(), f"Max retries exceeded: {e}")
                        consumer.commit(msg)
                    else:
                        time.sleep(1)
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    main()
