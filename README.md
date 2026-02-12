# price-ingester
Get price from market and insert to redis

# Alpaca Price Ingester

Real-time stock price ingester that connects to Alpaca's WebSocket API and stores data in Redis TimeSeries.

## Features

- 🔄 Real-time WebSocket connection to Alpaca Markets
- 📊 Subscribes to trades, quotes, and bars for specified symbols
- 💾 Stores price data in Redis TimeSeries format
- 🔁 Automatic reconnection with exponential backoff
- 📝 Comprehensive logging
- ⚡ Async/await architecture for high performance

## Setup

### 1. Install Dependencies

Setup virtual env and activate the env
```bash
python -m venv .venv
Linux:
source venv/bin/activate
Window:
.venv\Scripts\Activate
```

Install packages
```bash
pip install -r requirements.txt
```

### 2. Configure Environment

Copy `.env.example` to `.env` and fill in your credentials:

```bash
cp .env.example .env
```

Edit `.env` with your Alpaca API credentials:

```env
APP_ENV=dev
MYSQL_DB_PWD=your_password
ALPACA_API_KEY=your_api_key
ALPACA_API_SECRET=your_api_secret
REDIS_PASSWORD=your_password
```

### 3. Ensure Redis is Running

Make sure your Redis instance with TimeSeries module is running:

```bash
# Check if Redis is accessible
redis-cli ping
```

### 4. Run the Ingester

```bash
python scripts/Ingester.py
```

## Data Storage

### TimeSeries Data
- **Key Format**: `TS:{SYMBOL}` (e.g., `TS:V`)
- **Retention**: 30 days
- **Data**: Price points with millisecond timestamps

### Latest Trade
- **Key Format**: `TRADE:{SYMBOL}:latest` (e.g., `TRADE:V:latest`)
- **Fields**: price, size, timestamp, datetime

### Latest Quote
- **Key Format**: `QUOTE:{SYMBOL}:latest` (e.g., `QUOTE:V:latest`)
- **Fields**: bid, ask, spread, timestamp, datetime

### Bar Data (OHLCV)
- **Key Format**: `BAR:{SYMBOL}:{TIMESTAMP}` (e.g., `BAR:V:1738108800000`)
- **Fields**: open, high, low, close, volume, timestamp, datetime

## Querying Data

### Get Latest Price
```bash
redis-cli HGETALL TRADE:V:latest
```

### Get TimeSeries Data (Last Hour)
```bash
redis-cli TS.RANGE TS:V - + AGGREGATION avg 60000
```

### Get Last 100 Data Points
```bash
redis-cli TS.RANGE TS:V - + COUNT 100
```

## Architecture

```
┌──────────────────┐
│  Alpaca WebSocket│
│  (wss://...)     │
└────────┬─────────┘
         │
         │ JSON Messages
         ↓
┌─────────────────┐
│ AlpacaIngester  │
│  - Auth         │
│  - Subscribe    │
│  - Process      │
└────────┬────────┘
         │
         ↓
┌──────────────────┐
│  RedisManager    │
│  - TimeSeries    │
│  - Hash Storage  │
└────────┬─────────┘
         │
         ↓
┌──────────────────┐
│  Redis Sentinel  │
│  (Master/Replica)│
└──────────────────┘
```

## Customization

### Subscribe to Multiple Symbols

Edit `scripts/Ingester.py` and modify the symbols list:

```python
ingester = AlpacaIngester(
    alpaca_config=alpaca_config,
    redis_config=redis_config,
    symbols=['V', 'AAPL', 'MSFT', 'GOOGL']  # Add more symbols
)
```

### Adjust TimeSeries Retention

Modify the `ts_create` call in `initialize_redis()`:

```python
await self.redis_manager.ts_create(
    key=ts_key,
    retention=86400000 * 90,  # 90 days instead of 30
    labels={'symbol': symbol, 'source': 'alpaca'}
)
```

## Logging

Logs are written to:
- Console (stdout)
- `ingester.log` file

Log levels can be adjusted in the `logging.basicConfig()` call.

## Error Handling

The ingester includes:
- Automatic reconnection on connection loss
- Exponential backoff (5s → 5min max)
- Authentication retry logic
- Graceful shutdown on SIGINT/SIGTERM

## Monitoring

Check ingester status:
```bash
# View recent logs
tail -f ingester.log

# Check Redis connections
redis-cli CLIENT LIST | grep ingester

# Monitor TimeSeries data
redis-cli TS.INFO TS:V
```

## Troubleshooting

### "Authentication failed"
- Verify your Alpaca API key and secret in `.env`
- Check if your API keys are active in Alpaca dashboard

### "Connection refused" to Redis
- Ensure Redis Sentinel is running
- Verify `REDIS_SENTINEL_HOSTS` in `.env`
- Check network connectivity

### No data being stored
- Check logs in `ingester.log`
- Verify symbol 'V' is available in your Alpaca plan
- Ensure market is open (or use paper trading endpoint)

## License

MIT
