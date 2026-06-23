# CryptoStream

Real-time blockchain and market data streaming platform.

## Architecture

```
┌─────────────┐     ┌─────────────┐
│   Solana    │     │   Binance   │
│  Collector  │     │  Collector  │
└──────┬──────┘     └──────┬──────┘
       │                   │
       ▼                   ▼
┌──────────────────────────────────┐
│         Redpanda (Kafka)         │
│  Topics: solana.*, binance.*     │
└──────────────┬───────────────────┘
               │
               ▼
┌──────────────────────────────────┐
│         Python Consumer          │
│  - Consumes from Redpanda        │
│  - Writes to DuckDB              │
└──────────────────────────────────┘
               │
               ▼
┌──────────────────────────────────┐
│           DuckDB                 │
│  - binance_trades                │
│  - binance_depth                 │
│  - solana_transactions           │
│  - solana_validators             │
│  - solana_rewards                │
└──────────────────────────────────┘
```

## Quick Start

```bash
cd infra/docker
docker compose up -d
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| redpanda | 19092 | Kafka-compatible broker |
| redpanda-console | 8082 | Web UI for Redpanda |
| consumer | - | Writes to DuckDB |

## Topics

- `binance.trades` - BTCUSDT, ETHUSDT trades
- `binance.depth` - BTCUSDT orderbook depth
- `solana.transactions` - Recent transactions
- `solana.validators` - Validator info
- `solana.rewards` - Epoch rewards

## Querying Data

Connect to DuckDB:

```bash
docker exec -it consumer python -c "
import duckdb
conn = duckdb.connect('/data/cryptostream.db')
print(conn.execute('SELECT * FROM binance_trades LIMIT 10').fetchdf())
"
```

## Development

```bash
pip install -r requirements.txt
```

## Future Phases

- **Phase 2**: Flink stream processing (OHLC, VWAP, whale detection)
- **Phase 3**: Iceberg + MinIO data lake
- **Phase 4**: Next.js dashboard
- **Phase 5**: Schema registry, exactly-once, Prometheus metrics