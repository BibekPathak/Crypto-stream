import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from collectors.solana.kafka_producer import SolanaKafkaProducer
from collectors.solana.solana_client import SolanaClient


async def main():
    brokers = os.getenv("REDPANDA_BROKERS", "127.0.0.1:9092")
    rpc_url = os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")

    producer = SolanaKafkaProducer(brokers)
    producer.start()

    client = SolanaClient(rpc_url, producer)

    print("Starting Solana collector...")
    print(f"RPC: {rpc_url}")
    print("Streaming: transactions, validator info, epoch rewards")

    try:
        await asyncio.gather(
            client.subscribe_transactions(),
            client.subscribe_validators(),
            client.subscribe_epoch_rewards(),
        )
    finally:
        producer.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Solana collector stopped")