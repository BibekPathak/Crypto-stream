import asyncio
import json
import logging
import time
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

log = logging.getLogger(__name__)


class KafkaConsumer:
    TOPICS = [
        "binance.trades",
        "binance.depth",
        "solana.transactions",
        "solana.validators",
        "solana.rewards",
    ]

    def __init__(self, brokers: str, writer):
        self.brokers = brokers
        self.writer = writer
        self.consumer: Optional[Consumer] = None
        self._running = True

    async def start(self):
        await asyncio.to_thread(self._create_consumer)
        log.info(f"Consumer connected to {self.brokers}")

        await asyncio.to_thread(self._consume_loop)

    def _create_consumer(self):
        self.consumer = Consumer({
            "bootstrap.servers": self.brokers,
            "group.id": "cryptostream-consumer",
            "client.id": "cryptostream-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "broker.address.family": "v4",
            "allow.auto.create.topics": "true",
        })
        retry_count = 0
        max_retries = 5
        while retry_count < max_retries:
            try:
                self.consumer.subscribe(self.TOPICS)
                log.info(f"Subscribed to topics: {self.TOPICS}")
                return
            except KafkaException as e:
                log.warning(f"Failed to subscribe to some topics: {e}")
                retry_count += 1
                time.sleep(2)

    def _consume_loop(self):
        log.info("Consume loop started")
        batch = []
        batch_size = 100
        last_flush = time.time()

        while self._running:
            try:
                msg = self.consumer.poll(0.1)

                if msg is None:
                    if batch and time.time() - last_flush > 1:
                        self._flush_batch(batch)
                        batch = []
                        last_flush = time.time()
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        continue
                    else:
                        log.error(f"Consumer error: {msg.error()}")
                    continue

                topic = msg.topic()
                value = msg.value()

                try:
                    data = json.loads(value.decode("utf-8"))
                    batch.append((topic, data))

                    if len(batch) >= batch_size:
                        self._flush_batch(batch)
                        batch = []
                        last_flush = time.time()
                except json.JSONDecodeError as e:
                    log.error(f"Failed to decode message from {topic}: {e}")
            except Exception as e:
                log.error(f"Consume loop error: {e}")

        if batch:
            self._flush_batch(batch)

    def _flush_batch(self, batch):
        trades = []
        depths = []
        solana_txs = []
        validators = []
        rewards = []

        for topic, data in batch:
            if topic == "binance.trades":
                trades.append(data)
            elif topic == "binance.depth":
                depths.append(data)
            elif topic == "solana.transactions":
                solana_txs.append(data)
            elif topic == "solana.validators":
                validators.append(data)
            elif topic == "solana.rewards":
                rewards.append(data)

        try:
            if trades:
                self.writer.insert_trade_batch(trades)
            if depths:
                self.writer.insert_depth_batch(depths)
            if solana_txs:
                self.writer.insert_solana_tx_batch(solana_txs)
            if validators:
                self.writer.insert_validator_batch(validators)
            if rewards:
                self.writer.insert_reward_batch(rewards)
        except Exception as e:
            log.error(f"Error flushing batch: {e}")