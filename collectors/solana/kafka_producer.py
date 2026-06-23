import json
import logging
from typing import Optional

from confluent_kafka import Producer

log = logging.getLogger(__name__)


class SolanaKafkaProducer:
    def __init__(self, brokers: str):
        self.brokers = brokers
        self.producer: Optional[Producer] = None

    def _delivery_callback(self, err, msg):
        if err:
            log.error(f"Message delivery failed: {err}")
        else:
            log.debug(f"Delivered to {msg.topic()} [{msg.partition()}]")

    def start(self):
        self.producer = Producer({
            "bootstrap.servers": self.brokers,
            "client.id": "solana-collector",
            "acks": "all",
            "retries": 3,
            "broker.address.family": "v4",
        })
        log.info(f"Kafka producer connected to {self.brokers}")

    def send_transaction(self, tx: dict):
        self.producer.produce(
            "solana.transactions",
            key=tx.get("signature", "").encode("utf-8")[:64],
            value=json.dumps(tx).encode("utf-8"),
            callback=self._delivery_callback,
        )
        self.producer.poll(0)

    def send_validator(self, validator: dict):
        self.producer.produce(
            "solana.validators",
            key=validator.get("vote_pubkey", "").encode("utf-8"),
            value=json.dumps(validator).encode("utf-8"),
            callback=self._delivery_callback,
        )
        self.producer.poll(0)

    def send_reward(self, reward: dict):
        self.producer.produce(
            "solana.rewards",
            key=f"{reward.get('epoch')}-{reward.get('pubkey', '')}".encode("utf-8"),
            value=json.dumps(reward).encode("utf-8"),
            callback=self._delivery_callback,
        )
        self.producer.poll(0)

    def flush(self):
        self.producer.flush()

    def close(self):
        if self.producer:
            self.producer.flush()