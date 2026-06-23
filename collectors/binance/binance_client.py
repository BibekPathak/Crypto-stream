import asyncio
import json
import logging
from datetime import datetime

import websockets
from websockets.exceptions import ConnectionClosed

log = logging.getLogger(__name__)


class BinanceClient:
    BINANCE_WS_URL = "wss://stream.binance.com:9443/ws"

    def __init__(self, producer):
        self.producer = producer

    async def stream_trades(self, symbol: str):
        symbol = symbol.lower()
        stream_url = f"{self.BINANCE_WS_URL}/{symbol}@trade"

        while True:
            try:
                async with websockets.connect(stream_url) as ws:
                    log.info(f"Connected to {symbol} trade stream")
                    async for msg in ws:
                        data = json.loads(msg)
                        trade = self._parse_trade(data, symbol)
                        self.producer.send_trade(trade)
            except ConnectionClosed as e:
                log.warning(f"{symbol} trade stream closed: {e}, reconnecting...")
                await asyncio.sleep(5)
            except Exception as e:
                log.error(f"{symbol} trade stream error: {e}, reconnecting...")
                await asyncio.sleep(5)

    async def stream_depth(self, symbol: str, level: int = 20):
        symbol = symbol.lower()
        stream_url = f"{self.BINANCE_WS_URL}/{symbol}@depth{level}"

        while True:
            try:
                async with websockets.connect(stream_url) as ws:
                    log.info(f"Connected to {symbol} depth stream")
                    async for msg in ws:
                        data = json.loads(msg)
                        depth = self._parse_depth(data, symbol)
                        self.producer.send_depth(depth)
            except ConnectionClosed as e:
                log.warning(f"{symbol} depth stream closed: {e}, reconnecting...")
                await asyncio.sleep(5)
            except Exception as e:
                log.error(f"{symbol} depth stream error: {e}, reconnecting...")
                await asyncio.sleep(5)

    def _parse_trade(self, data: dict, symbol: str) -> dict:
        return {
            "symbol": symbol.upper(),
            "trade_id": data["t"],
            "price": float(data["p"]),
            "quantity": float(data["q"]),
            "quote_quantity": float(data["p"]) * float(data["q"]),
            "trade_time": data["T"],
            "is_buyer_maker": data["m"],
            "timestamp": datetime.utcnow().isoformat(),
        }

    def _parse_depth(self, data: dict, symbol: str) -> dict:
        return {
            "symbol": symbol.upper(),
            "bids": [[float(p), float(q)] for p, q in data.get("bids", [])],
            "asks": [[float(p), float(q)] for p, q in data.get("asks", [])],
            "last_update_id": data.get("lastUpdateId"),
            "timestamp": datetime.utcnow().isoformat(),
        }