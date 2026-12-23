import json
import os
import uuid
import time
import logging
from typing import Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("producer")

app = FastAPI(title="Financial Transaction Producer")

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-0.kafka-headless:9092,kafka-1.kafka-headless:9092,kafka-2.kafka-headless:9092",
)
TOPIC = os.getenv("KAFKA_TOPIC", "financial-transactions")

conf = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
    "retries": 5,
    "retry.backoff.ms": 500,
    "delivery.timeout.ms": 10000,
}

producer = Producer(conf)

class TransactionEvent(BaseModel):
    event_id: Optional[str] = None
    account_id: str
    event_type: str
    amount: float
    timestamp: Optional[float] = None
    corrupt_payload: Optional[bool] = False

def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Delivery failed for key={msg.key()}: {err}")
    else:
        key_str = msg.key().decode("utf-8") if msg.key() else ""
        logger.info(
            f"Delivered to topic={msg.topic()} partition={msg.partition()} "
            f"offset={msg.offset()} key={key_str}"
        )

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/transaction")
def produce_transaction(event: TransactionEvent):
    event_id = event.event_id or str(uuid.uuid4())
    ts = event.timestamp or time.time()

    if event.corrupt_payload:
        raw_value = "INVALID_CORRUPT_PAYLOAD_NOT_JSON"
        producer.produce(
            TOPIC,
            key=event.account_id.encode("utf-8"),
            value=raw_value.encode("utf-8"),
            callback=delivery_report,
        )
        producer.flush()
        return {"status": "sent_corrupt", "account_id": event.account_id}

    payload = {
        "event_id": event_id,
        "account_id": event.account_id,
        "event_type": event.event_type,
        "amount": event.amount,
        "timestamp": ts,
    }

    try:
        producer.produce(
            TOPIC,
            key=event.account_id.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        producer.flush()
        return {"status": "produced", "event": payload}
    except Exception as e:
        logger.error(f"Error producing message: {e}")
        raise HTTPException(status_code=500, detail=str(e))
