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

from collectors.binance.binance_client import BinanceClient
from collectors.binance.kafka_producer import BinanceKafkaProducer


async def main():
    brokers = os.getenv("REDPANDA_BROKERS", "127.0.0.1:9092")
    log.info(f"Connecting to Redpanda at {brokers}")

    producer = BinanceKafkaProducer(brokers)
    try:
        producer.start()
    except Exception as e:
        log.error(f"Failed to start Kafka producer: {e}")
        return

    client = BinanceClient(producer)

    log.info("Starting Binance collector...")
    log.info(f"Streaming: BTCUSDT trades, ETHUSDT trades, BTCUSDT depth")

    try:
        await asyncio.gather(
            client.stream_trades("btcusdt"),
            client.stream_trades("ethusdt"),
            client.stream_depth("btcusdt"),
        )
    finally:
        producer.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Binance collector stopped")