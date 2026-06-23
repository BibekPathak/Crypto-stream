import asyncio
import logging
import os
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
log = logging.getLogger(__name__)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from consumer.duckdb_writer import DuckDBWriter
from consumer.kafka_consumer import KafkaConsumer


async def main():
    brokers = os.getenv("REDPANDA_BROKERS", "127.0.0.1:9092")
    db_path = os.getenv("DUCKDB_PATH", "/data/cryptostream.db")

    log.info(f"Connecting to Redpanda at {brokers}")

    writer = DuckDBWriter(db_path)
    await writer.initialize()

    consumer = KafkaConsumer(brokers, writer)

    log.info("Starting consumer...")
    log.info(f"Writing to: {db_path}")
    log.info("Topics: binance.trades, binance.depth, solana.transactions, solana.validators, solana.rewards")

    await consumer.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Consumer stopped")