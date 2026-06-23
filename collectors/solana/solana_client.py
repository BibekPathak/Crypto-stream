import asyncio
import json
import logging
from datetime import datetime
from typing import Optional

import aiohttp
from solana.rpc.websocket_api import connect
from solders.pubkey import Pubkey

log = logging.getLogger(__name__)


class SolanaClient:
    def __init__(self, rpc_url: str, producer):
        self.rpc_url = rpc_url
        self.producer = producer
        self.ws_url = rpc_url.replace("https", "wss").replace("http", "ws")

    async def subscribe_transactions(self):
        while True:
            try:
                async with connect(self.ws_url) as ws:
                    log.info("Subscribed to Solana transaction feed")
                    await ws.logs_subscribe()
                    first = await ws.recv()

                    if hasattr(first, 'result') and first.result is None:
                        await ws.cancel()
                        continue

                    async for msg in ws:
                        if hasattr(msg, 'params') and hasattr(msg.params, 'result'):
                            logs = msg.params.result
                            if logs and hasattr(logs, 'value'):
                                for log_entry in logs.value:
                                    tx = self._parse_transaction_log(log_entry)
                                    if tx:
                                        self.producer.send_transaction(tx)
            except Exception as e:
                log.error(f"Transaction subscription error: {e}")
                await asyncio.sleep(5)

    async def subscribe_validators(self):
        while True:
            try:
                await self._fetch_validators()
                await asyncio.sleep(60)
            except Exception as e:
                log.error(f"Validator fetch error: {e}")
                await asyncio.sleep(60)

    async def subscribe_epoch_rewards(self):
        last_epoch = None
        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(
                        f"{self.rpc_url}/getEpochInfo",
                        json={"jsonrpc": "2.0", "id": 1, "method": "getEpochInfo"},
                    ) as resp:
                        data = await resp.json()
                        if "result" in data:
                            current_epoch = data["result"]["epoch"]
                            if current_epoch != last_epoch:
                                rewards = await self._fetch_epoch_rewards(current_epoch)
                                for reward in rewards:
                                    self.producer.send_reward(reward)
                                last_epoch = current_epoch
                await asyncio.sleep(300)
            except Exception as e:
                log.error(f"Epoch rewards error: {e}")
                await asyncio.sleep(60)

    async def _fetch_validators(self):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{self.rpc_url}/getVoteAccounts",
                    json={"jsonrpc": "2.0", "id": 1, "method": "getVoteAccounts"},
                ) as resp:
                    data = await resp.json()
                    if "result" in data:
                        for validator in data["result"]["current"]:
                            v = self._parse_validator(validator)
                            self.producer.send_validator(v)
        except Exception as e:
            log.error(f"Error fetching validators: {e}")

    async def _fetch_epoch_rewards(self, epoch: int):
        rewards = []
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{self.rpc_url}/getEpochReward",
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "getEpochReward",
                        "params": [{"epoch": epoch}],
                    },
                ) as resp:
                    data = await resp.json()
                    if "result" in data and data["result"]:
                        for reward in data["result"]:
                            rewards.append(self._parse_reward(reward, epoch))
        except Exception as e:
            log.error(f"Error fetching epoch rewards: {e}")
        return rewards

    def _parse_transaction_log(self, log_entry) -> Optional[dict]:
        try:
            return {
                "signature": str(log_entry.signature) if hasattr(log_entry, 'signature') else None,
                "slot": log_entry.slot if hasattr(log_entry, 'slot') else None,
                "logs": [str(l) for l in log_entry.log_messages] if hasattr(log_entry, 'log_messages') else [],
                "err": log_entry.err if hasattr(log_entry, 'err') else None,
                "timestamp": datetime.utcnow().isoformat(),
            }
        except Exception as e:
            log.error(f"Error parsing transaction log: {e}")
            return None

    def _parse_validator(self, validator: dict) -> dict:
        return {
            "vote_pubkey": validator.get("votePubkey"),
            "commission": validator.get("commission"),
            "activated_stake": validator.get("activatedStake"),
            "last_vote": validator.get("lastVote"),
            "_root_slot": validator.get("rootSlot"),
            "epoch": validator.get("epoch"),
            "epoch_credits": validator.get("epochCredits"),
            "node_pubkey": validator.get("nodePubkey"),
            "timestamp": datetime.utcnow().isoformat(),
        }

    def _parse_reward(self, reward: dict, epoch: int) -> dict:
        return {
            "epoch": epoch,
            "pubkey": reward.get("pubkey"),
            "lamports": reward.get("lamports"),
            "post_balance": reward.get("postBalance"),
            "reward_type": reward.get("rewardType"),
            "timestamp": datetime.utcnow().isoformat(),
        }