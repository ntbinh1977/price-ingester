import logging
import json
import asyncio
import os
import sys
import websockets
from datetime import datetime, time
from typing import Optional
from pathlib import Path
import pytz

# Add parent directory to path to import managers
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from models.app_config import AlpacaConfig
from managers.redis_manager import RedisManager

class AlpacaIngester:
    """
    Ingests real-time stock data from Alpaca WebSocket API
    and stores it in Redis TimeSeries.
    """
    
    def __init__(
        self,
        alpaca_config: AlpacaConfig,
        redis_manager: RedisManager,
        logger: Optional[logging.Logger] = None,
        symbols: list[str] | None = None,
        auto_stop_at_market_close: bool = True,
        symbol_file: Optional[str] = None
    ):
        """
        Initialize the ingester.
        
        Args:
            alpaca_config: Alpaca WebSocket configuration
            redis_manager: RedisManager instance
            logger: Logger instance
            symbols: List of stock symbols to subscribe to (default: ['V'])
            auto_stop_at_market_close: Automatically stop when market closes (default: True)
            symbol_file: Path to symbol list file for dynamic reloading
        """
        self.alpaca_config = alpaca_config
        self.symbols = symbols or ['V']
        self.logger = logger or logging.getLogger(__name__)
        self.redis_manager: RedisManager = redis_manager
        self.websocket = None
        self.running = False
        self.reconnect_delay = 5  # seconds
        self.max_reconnect_delay = 300  # 5 minutes
        self.auto_stop_at_market_close = auto_stop_at_market_close
        self.symbol_file = symbol_file
        self.last_file_mtime = None
        
        # Initialize file modification time
        if self.symbol_file and Path(self.symbol_file).exists():
            self.last_file_mtime = Path(self.symbol_file).stat().st_mtime
        
        # US market hours (Eastern Time)
        self.market_timezone = pytz.timezone('America/New_York')
        self.market_open_time = time(9, 30)   # 9:30 AM ET
        self.market_close_time = time(16, 0)  # 4:00 PM ET
    
    def is_market_open(self) -> bool:
        """Check if the market is currently open."""
        now_et = datetime.now(self.market_timezone)
        current_time = now_et.time()
        
        # Check if it's a weekday (Monday=0, Sunday=6)
        if now_et.weekday() >= 5:  # Saturday or Sunday
            return False
        
        # Check if within market hours
        return self.market_open_time <= current_time <= self.market_close_time
    
    def parse_timestamp(self, timestamp) -> int:
        """
        Parse timestamp from various formats to milliseconds.
        
        Args:
            timestamp: Can be nanoseconds (int), ISO string, or milliseconds
            
        Returns:
            Timestamp in milliseconds (int)
        """
        if timestamp is None:
            return 0
        
        # If it's already an integer, assume it's nanoseconds and convert
        if isinstance(timestamp, int):
            # If it's a very large number, likely nanoseconds
            if timestamp > 1_000_000_000_000:  # Year 2001 in milliseconds
                return timestamp // 1_000_000
            # Otherwise assume it's already milliseconds
            return timestamp
        
        # If it's a string, parse ISO format
        if isinstance(timestamp, str):
            try:
                # Parse ISO format like '2026-01-29T14:39:09.813151673Z'
                dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
                return int(dt.timestamp() * 1000)
            except Exception as e:
                self.logger.error(f"Failed to parse timestamp string '{timestamp}': {e}")
                return 0
        
        return 0
    
    def check_symbol_file_changed(self) -> bool:
        """Check if the symbol file has been modified."""
        if not self.symbol_file:
            return False
        
        path = Path(self.symbol_file)
        if not path.exists():
            return False
        
        current_mtime = path.stat().st_mtime
        
        # First time check - just store the time, don't report as changed
        if self.last_file_mtime is None:
            self.last_file_mtime = current_mtime
            return False
        
        # Check if file was modified
        if current_mtime != self.last_file_mtime:
            self.last_file_mtime = current_mtime
            return True
        
        return False
    
    def load_symbols_from_file(self) -> list[str]:
        """Load symbols from the symbol file."""
        if not self.symbol_file:
            return self.symbols
        
        path = Path(self.symbol_file)
        if not path.exists():
            self.logger.warning(f"Symbol file not found: {self.symbol_file}")
            return self.symbols
        
        try:
            symbols = []
            with open(path, 'r') as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith('#'):
                        symbols.append(line.upper())
            
            if symbols:
                self.logger.info(f"Loaded {len(symbols)} symbols from file: {symbols}")
                return symbols
            else:
                self.logger.warning(f"No symbols in file, keeping current: {self.symbols}")
                return self.symbols
                
        except Exception as e:
            self.logger.error(f"Error loading symbols from file: {e}")
            return self.symbols
    
    async def resubscribe_symbols(self, websocket):
        """Reload symbols from file and resubscribe."""
        new_symbols = self.load_symbols_from_file()
        
        if set(new_symbols) != set(self.symbols):
            self.logger.info(f"Symbol list changed. Old: {self.symbols}, New: {new_symbols}")
            self.symbols = new_symbols
            
            # Resubscribe with new symbol list
            await self.subscribe(websocket, self.symbols)
        else:
            self.logger.debug("Symbol list unchanged")
        
    async def authenticate(self, websocket):
        """
        Authenticate with Alpaca WebSocket.
        Args:
            websocket: WebSocket connection
        """
        auth_message = {
            "action": "auth",
            "key": self.alpaca_config.api_key.get_secret_value(),
            "secret": self.alpaca_config.api_secret.get_secret_value()
        }
        await websocket.send(json.dumps(auth_message))
        
        # Wait for connection confirmation
        response1 = await websocket.recv()
        conn_response = json.loads(response1)
        self.logger.info(f"Connection response: {conn_response}")
        
        # Wait for auth response
        response2 = await websocket.recv()
        auth_response = json.loads(response2)
        self.logger.info(f"Auth response: {auth_response}")
        
        if auth_response[0].get('T') == 'success' and auth_response[0].get('msg') == 'authenticated':
            self.logger.info("Successfully authenticated with Alpaca")
            return True
        else:
            self.logger.error(f"Authentication failed: {auth_response}")
            return False
    
    async def subscribe(self, websocket, symbols: list[str]):
        """
        Subscribe to stock symbols.
        
        Args:
            websocket: WebSocket connection
            symbols: List of stock symbols
        """
        subscribe_message = {
            "action": "subscribe",
            "trades": symbols,
            "quotes": symbols,
            "bars": symbols
        }
        await websocket.send(json.dumps(subscribe_message))
        self.logger.info(f"Subscribed to symbols: {', '.join(symbols)}")
    
    async def process_message(self, message: str):
        """
        Process incoming WebSocket message and store in Redis.
        
        Args:
            message: JSON message from WebSocket
        """
        try:
            data = json.loads(message)
            
            # Data comes as array of messages
            for msg in data:
                msg_type = msg.get('T')
                
                # Process trades
                if msg_type == 't':
                    await self.process_trade(msg)
                    
                # Process quotes
                elif msg_type == 'q':
                    await self.process_quote(msg)
                    
                # Process bars
                elif msg_type == 'b':
                    await self.process_bar(msg)
                    
                # Log subscription confirmations
                elif msg_type == 'subscription':
                    self.logger.info(f"Subscription confirmed: {msg}")
                    
        except json.JSONDecodeError as e:
            self.logger.error(f"Failed to decode message: {e}")
        except Exception as e:
            self.logger.error(f"Error processing message: {e}", exc_info=True)
    
    async def process_trade(self, trade: dict):
        """
        Process trade data and store in Redis TimeSeries.
        
        Args:
            trade: Trade message dictionary
        """
        try:
            symbol = trade.get('S')  # Symbol
            price = trade.get('p')   # Price
            size = trade.get('s')    # Size
            timestamp = trade.get('t')  # Timestamp
            
            if not all([symbol, price, timestamp]):
                self.logger.warning(f"Incomplete trade data: {trade}")
                return
            
            # Parse timestamp to milliseconds
            timestamp_ms = self.parse_timestamp(timestamp)
            
            # Store price in TimeSeries
            ts_key = f"TS:{symbol}"
            await self.redis_manager.ts_add(
                key=ts_key,
                timestamp=str(timestamp_ms),
                value=float(price)
            )
            
            # Also store metadata in a hash for latest trade info
            trade_key = f"TRADE:{symbol}:latest"
            await self.redis_manager.hash_set(
                key=trade_key,
                mapping={
                    'price': str(price),
                    'size': str(size),
                    'timestamp': str(timestamp_ms),
                    'datetime': datetime.fromtimestamp(timestamp_ms / 1000).isoformat()
                }
            )
            
            self.logger.debug(f"Stored trade: {symbol} @ ${price} (size: {size})")
            
        except Exception as e:
            self.logger.error(f"Error processing trade: {e}", exc_info=True)
    
    async def process_quote(self, quote: dict):
        """
        Process quote data and optionally store in Redis.
        
        Args:
            quote: Quote message dictionary
        """
        try:
            symbol = quote.get('S')
            bid_price = quote.get('bp')
            ask_price = quote.get('ap')
            timestamp = quote.get('t')
            
            if not all([symbol, timestamp]):
                return
            
            timestamp_ms = self.parse_timestamp(timestamp)
            
            # Store latest quote in hash
            quote_key = f"QUOTE:{symbol}:latest"
            await self.redis_manager.hash_set(
                key=quote_key,
                mapping={
                    'bid': str(bid_price) if bid_price else '0',
                    'ask': str(ask_price) if ask_price else '0',
                    'spread': str(ask_price - bid_price) if (ask_price and bid_price) else '0',
                    'timestamp': str(timestamp_ms),
                    'datetime': datetime.fromtimestamp(timestamp_ms / 1000).isoformat()
                }
            )
            
            self.logger.debug(f"Updated quote: {symbol} bid=${bid_price} ask=${ask_price}")
            
        except Exception as e:
            self.logger.error(f"Error processing quote: {e}", exc_info=True)
    
    async def process_bar(self, bar: dict):
        """
        Process bar (OHLCV) data and store in Redis.
        
        Args:
            bar: Bar message dictionary
        """
        try:
            symbol = bar.get('S')
            open_price = bar.get('o')
            high_price = bar.get('h')
            low_price = bar.get('l')
            close_price = bar.get('c')
            volume = bar.get('v')
            timestamp = bar.get('t')
            
            if not all([symbol, close_price, timestamp]):
                return
            
            timestamp_ms = self.parse_timestamp(timestamp)
            
            # Store OHLCV data in a hash
            bar_key = f"BAR:{symbol}:{timestamp_ms}"
            await self.redis_manager.hash_set(
                key=bar_key,
                mapping={
                    'open': str(open_price),
                    'high': str(high_price),
                    'low': str(low_price),
                    'close': str(close_price),
                    'volume': str(volume),
                    'timestamp': str(timestamp_ms),
                    'datetime': datetime.fromtimestamp(timestamp_ms / 1000).isoformat()
                }
            )
            
            self.logger.debug(f"Stored bar: {symbol} OHLC={open_price}/{high_price}/{low_price}/{close_price}")
            
        except Exception as e:
            self.logger.error(f"Error processing bar: {e}", exc_info=True)
    
    async def run(self):
        """
        Main run loop with automatic reconnection.
        """
        self.running = True
        
        # Check if market is open before starting
        if self.auto_stop_at_market_close and not self.is_market_open():
            self.logger.warning("Market is currently closed. Ingester will not start.")
            return
        
        while self.running:
            reconnect_delay = self.reconnect_delay
            
            # Check market hours periodically
            if self.auto_stop_at_market_close and not self.is_market_open():
                self.logger.info("Market has closed. Stopping ingester...")
                await self.stop()
                break
            
            try:
                self.logger.info(f"Connecting to Alpaca WebSocket: {self.alpaca_config.ws_url}")
                
                async with websockets.connect(
                    self.alpaca_config.ws_url,
                    ping_interval=20,
                    ping_timeout=10
                ) as websocket:
                    self.websocket = websocket
                    
                    # Authenticate
                    if not await self.authenticate(websocket):
                        self.logger.error("Authentication failed, retrying in 30 seconds...")
                        await asyncio.sleep(30)
                        continue
                    
                    # Subscribe to symbols
                    await self.subscribe(websocket, self.symbols)
                    
                    self.logger.info("Connected and listening for messages...")
                    
                    # Track message count for periodic file checks
                    message_count = 0
                    
                    # Stay connected and process messages until disconnection
                    async for message in websocket:
                        if not self.running:
                            break
                        
                        # Check market hours every message (lightweight check)
                        if self.auto_stop_at_market_close and not self.is_market_open():
                            self.logger.info("Market closed during session. Stopping ingester...")
                            await self.stop()
                            break
                        
                        # Check for symbol file changes every 100 messages (~every few seconds)
                        message_count += 1
                        if self.symbol_file and message_count % 100 == 0:
                            if self.check_symbol_file_changed():
                                self.logger.info("Symbol file changed, resubscribing...")
                                await self.resubscribe_symbols(websocket)
                        if message_count % 1000000 == 0:
                            message_count = 0  # Prevent overflow
                            self.logger.debug("Processed: 1000000 messages. Reset message count to prevent overflow")
                        # Handle both string and bytes messages
                        if isinstance(message, bytes):
                            message = message.decode('utf-8')
                        await self.process_message(message)
                        
            except websockets.exceptions.ConnectionClosed as e:
                if self.running:
                    self.logger.warning(f"WebSocket connection closed: {e}. Reconnecting in {reconnect_delay}s...")
                    await asyncio.sleep(reconnect_delay)
                
            except Exception as e:
                if self.running:
                    self.logger.error(f"Error in WebSocket connection: {e}. Reconnecting in {reconnect_delay}s...", exc_info=True)
                    await asyncio.sleep(reconnect_delay)
                
            finally:
                self.websocket = None
    
    async def stop(self):
        """Stop the ingester gracefully."""
        self.logger.info("Stopping ingester...")
        self.running = False
        
        # Close websocket with error handling
        if self.websocket:
            try:
                await asyncio.wait_for(self.websocket.close(), timeout=2.0)
            except asyncio.TimeoutError:
                self.logger.warning("WebSocket close timed out")
            except Exception as e:
                self.logger.warning(f"Error closing WebSocket: {e}")
        
        # Close Redis connection with error handling
        if self.redis_manager:
            try:
                await asyncio.wait_for(self.redis_manager.close(), timeout=2.0)
            except asyncio.TimeoutError:
                self.logger.warning("Redis close timed out")
            except Exception as e:
                self.logger.warning(f"Error closing Redis: {e}")
            
        self.logger.info("Ingester stopped")
