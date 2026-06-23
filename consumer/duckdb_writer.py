import asyncio
import duckdb
import json
import logging
import os
from datetime import datetime
from typing import Optional

log = logging.getLogger(__name__)


class DuckDBWriter:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn: Optional[duckdb.DuckDBPyConnection] = None

    async def initialize(self):
        await asyncio.to_thread(self._create_connection)
        await asyncio.to_thread(self._create_tables)
        log.info(f"DuckDB initialized at {self.db_path}")

    def _create_connection(self):
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        self.conn = duckdb.connect(self.db_path)

    def _create_tables(self):
        self.conn.execute("""
            CREATE SEQUENCE IF NOT EXISTS trade_id START 1;
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS binance_trades (
                id BIGINT DEFAULT nextval('trade_id'),
                symbol VARCHAR,
                trade_id BIGINT,
                price DOUBLE,
                quantity DOUBLE,
                quote_quantity DOUBLE,
                trade_time BIGINT,
                is_buyer_maker BOOLEAN,
                event_time TIMESTAMP,
                UNIQUE(symbol, trade_id)
            )
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS binance_depth (
                id BIGINT DEFAULT nextval('trade_id'),
                symbol VARCHAR,
                bids JSON,
                asks JSON,
                last_update_id BIGINT,
                event_time TIMESTAMP,
                UNIQUE(symbol, last_update_id)
            )
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS solana_transactions (
                signature VARCHAR PRIMARY KEY,
                slot BIGINT,
                logs JSON,
                err JSON,
                event_time TIMESTAMP
            )
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS solana_validators (
                vote_pubkey VARCHAR PRIMARY KEY,
                commission INTEGER,
                activated_stake BIGINT,
                last_vote BIGINT,
                root_slot BIGINT,
                epoch BIGINT,
                epoch_credits JSON,
                node_pubkey VARCHAR,
                event_time TIMESTAMP
            )
        """)

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS solana_rewards (
                id INTEGER DEFAULT nextval('trade_id'),
                epoch BIGINT,
                pubkey VARCHAR,
                lamports BIGINT,
                post_balance BIGINT,
                reward_type VARCHAR,
                event_time TIMESTAMP,
                UNIQUE(epoch, pubkey)
            )
        """)

        self.conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_trades_symbol_time 
            ON binance_trades(symbol, event_time)
        """)

        self.conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_validators_epoch 
            ON solana_validators(epoch)
        """)

    async def insert_trade(self, data: dict):
        await asyncio.to_thread(self._insert_trade, data)

    def _insert_trade(self, data: dict):
        try:
            self.conn.execute("""
                INSERT INTO binance_trades (symbol, trade_id, price, quantity, quote_quantity, trade_time, is_buyer_maker, event_time)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, trade_id) DO NOTHING
            """, [
                data["symbol"],
                data["trade_id"],
                data["price"],
                data["quantity"],
                data["quote_quantity"],
                data["trade_time"],
                data["is_buyer_maker"],
                datetime.fromisoformat(data["timestamp"]),
            ])
        except Exception as e:
            log.error(f"Error inserting trade: {e}")

    async def insert_depth(self, data: dict):
        await asyncio.to_thread(self._insert_depth, data)

    def _insert_depth(self, data: dict):
        try:
            self.conn.execute("""
                INSERT INTO binance_depth (symbol, bids, asks, last_update_id, event_time)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(symbol, last_update_id) DO NOTHING
            """, [
                data["symbol"],
                json.dumps(data["bids"]),
                json.dumps(data["asks"]),
                data["last_update_id"],
                datetime.fromisoformat(data["timestamp"]),
            ])
        except Exception as e:
            log.error(f"Error inserting depth: {e}")

    async def insert_solana_tx(self, data: dict):
        await asyncio.to_thread(self._insert_solana_tx, data)

    def _insert_solana_tx(self, data: dict):
        try:
            self.conn.execute("""
                INSERT INTO solana_transactions (signature, slot, logs, err, event_time)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(signature) DO NOTHING
            """, [
                data["signature"],
                data["slot"],
                json.dumps(data.get("logs", [])),
                json.dumps(data.get("err")),
                datetime.fromisoformat(data["timestamp"]),
            ])
        except Exception as e:
            log.error(f"Error inserting solana tx: {e}")

    async def insert_validator(self, data: dict):
        await asyncio.to_thread(self._insert_validator, data)

    def _insert_validator(self, data: dict):
        try:
            self.conn.execute("""
                INSERT INTO solana_validators (vote_pubkey, commission, activated_stake, last_vote, root_slot, epoch, epoch_credits, node_pubkey, event_time)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(vote_pubkey) DO UPDATE SET
                    commission = excluded.commission,
                    activated_stake = excluded.activated_stake,
                    last_vote = excluded.last_vote,
                    root_slot = excluded.root_slot,
                    epoch = excluded.epoch,
                    epoch_credits = excluded.epoch_credits,
                    event_time = excluded.event_time
            """, [
                data["vote_pubkey"],
                data["commission"],
                data["activated_stake"],
                data["last_vote"],
                data.get("_root_slot"),
                data["epoch"],
                json.dumps(data.get("epoch_credits", [])),
                data["node_pubkey"],
                datetime.fromisoformat(data["timestamp"]),
            ])
        except Exception as e:
            log.error(f"Error inserting validator: {e}")

    async def insert_reward(self, data: dict):
        await asyncio.to_thread(self._insert_reward, data)

    def _insert_reward(self, data: dict):
        try:
            self.conn.execute("""
                INSERT INTO solana_rewards (epoch, pubkey, lamports, post_balance, reward_type, event_time)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(epoch, pubkey) DO NOTHING
            """, [
                data["epoch"],
                data["pubkey"],
                data["lamports"],
                data["post_balance"],
                data.get("reward_type"),
                datetime.fromisoformat(data["timestamp"]),
            ])
        except Exception as e:
            log.error(f"Error inserting reward: {e}")

    def insert_trade_sync(self, data: dict):
        self._insert_trade(data)

    def insert_depth_sync(self, data: dict):
        self._insert_depth(data)

    def insert_solana_tx_sync(self, data: dict):
        self._insert_solana_tx(data)

    def insert_validator_sync(self, data: dict):
        self._insert_validator(data)

    def insert_reward_sync(self, data: dict):
        self._insert_reward(data)

    def insert_trade_batch(self, batch: list):
        if not batch:
            return
        try:
            self.conn.executemany("""
                INSERT INTO binance_trades (symbol, trade_id, price, quantity, quote_quantity, trade_time, is_buyer_maker, event_time)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, trade_id) DO NOTHING
            """, [
                [
                    data["symbol"],
                    data["trade_id"],
                    data["price"],
                    data["quantity"],
                    data["quote_quantity"],
                    data["trade_time"],
                    data["is_buyer_maker"],
                    datetime.fromisoformat(data["timestamp"]),
                ]
                for data in batch
            ])
        except Exception as e:
            log.error(f"Error inserting trade batch: {e}")

    def insert_depth_batch(self, batch: list):
        if not batch:
            return
        try:
            self.conn.executemany("""
                INSERT INTO binance_depth (symbol, bids, asks, last_update_id, event_time)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(symbol, last_update_id) DO NOTHING
            """, [
                [
                    data["symbol"],
                    json.dumps(data["bids"]),
                    json.dumps(data["asks"]),
                    data["last_update_id"],
                    datetime.fromisoformat(data["timestamp"]),
                ]
                for data in batch
            ])
        except Exception as e:
            log.error(f"Error inserting depth batch: {e}")

    def insert_solana_tx_batch(self, batch: list):
        if not batch:
            return
        try:
            self.conn.executemany("""
                INSERT INTO solana_transactions (signature, slot, logs, err, event_time)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(signature) DO NOTHING
            """, [
                [
                    data["signature"],
                    data["slot"],
                    json.dumps(data.get("logs", [])),
                    json.dumps(data.get("err")),
                    datetime.fromisoformat(data["timestamp"]),
                ]
                for data in batch
            ])
        except Exception as e:
            log.error(f"Error inserting solana tx batch: {e}")

    def insert_validator_batch(self, batch: list):
        if not batch:
            return
        try:
            self.conn.executemany("""
                INSERT INTO solana_validators (vote_pubkey, commission, activated_stake, last_vote, root_slot, epoch, epoch_credits, node_pubkey, event_time)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(vote_pubkey) DO UPDATE SET
                    commission = excluded.commission,
                    activated_stake = excluded.activated_stake,
                    last_vote = excluded.last_vote,
                    root_slot = excluded.root_slot,
                    epoch = excluded.epoch,
                    epoch_credits = excluded.epoch_credits,
                    event_time = excluded.event_time
            """, [
                [
                    data["vote_pubkey"],
                    data["commission"],
                    data["activated_stake"],
                    data["last_vote"],
                    data.get("_root_slot"),
                    data["epoch"],
                    json.dumps(data.get("epoch_credits", [])),
                    data["node_pubkey"],
                    datetime.fromisoformat(data["timestamp"]),
                ]
                for data in batch
            ])
        except Exception as e:
            log.error(f"Error inserting validator batch: {e}")

    def insert_reward_batch(self, batch: list):
        if not batch:
            return
        try:
            self.conn.executemany("""
                INSERT INTO solana_rewards (epoch, pubkey, lamports, post_balance, reward_type, event_time)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(epoch, pubkey) DO NOTHING
            """, [
                [
                    data["epoch"],
                    data["pubkey"],
                    data["lamports"],
                    data["post_balance"],
                    data.get("reward_type"),
                    datetime.fromisoformat(data["timestamp"]),
                ]
                for data in batch
            ])
        except Exception as e:
            log.error(f"Error inserting reward batch: {e}")