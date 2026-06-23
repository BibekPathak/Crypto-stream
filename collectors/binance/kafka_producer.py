import json
import logging
from typing import Optional

from confluent_kafka import Producer

log = logging.getLogger(__name__)


class BinanceKafkaProducer:
    def __init__(self, brokers: str):
        self.brokers = brokers
        self.producer: Optional[Producer] = None

    def _delivery_callback(self, err, msg):
        if err:
            log.error(f"Message delivery failed: {err}")
        else:
            log.debug(f"Delivered to {msg.topic()} [{msg.partition()}]")

    def start(self):
        log.info(f"Creating Kafka producer for {self.brokers}")
        self.producer = Producer({
            "bootstrap.servers": self.brokers,
            "client.id": "binance-collector",
            "acks": "all",
            "retries": 3,
            "broker.address.family": "v4",
        })
        log.info("Kafka producer created successfully")

    def send_trade(self, trade: dict):
        try:
            self.producer.produce(
                "binance.trades",
                key=trade["symbol"].encode("utf-8"),
                value=json.dumps(trade).encode("utf-8"),
                callback=self._delivery_callback,
            )
            self.producer.poll(0)
        except Exception as e:
            log.error(f"Error sending trade: {e}")

    def send_depth(self, depth: dict):
        try:
            self.producer.produce(
                "binance.depth",
                key=depth["symbol"].encode("utf-8"),
                value=json.dumps(depth).encode("utf-8"),
                callback=self._delivery_callback,
            )
            self.producer.poll(0)
        except Exception as e:
            log.error(f"Error sending depth: {e}")

    def flush(self):
        self.producer.flush()

    def close(self):
        if self.producer:
            self.producer.flush()