"""
Alpaca WebSocket Ingester for Stock Data
Connects to Alpaca's WebSocket stream, subscribes to symbols from config file,
and stores the data in Redis TimeSeries.
"""

import asyncio
import logging
import os
import sys
from pathlib import Path

# Add parent directory to path to import managers
# sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from managers.config_helper import ConfigHelper
from managers.redis_manager import RedisManager
from ingester.alpaca_ingester import AlpacaIngester


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('ingester.log')
    ]
)
logger = logging.getLogger(__name__)


def read_symbol_list(file_path: str) -> list[str]:
    """
    Read symbols from a text file.
    
    Args:
        file_path: Path to the symbol list file
        
    Returns:
        List of symbols (one per line, comments and empty lines ignored)
    """
    symbols = []
    path = Path(file_path)
    
    if not path.exists():
        logger.warning(f"Symbol list file not found: {file_path}. Using default ['V']")
        return ['V']
    
    try:
        with open(path, 'r') as f:
            for line in f:
                line = line.strip()
                # Skip empty lines and comments
                if line and not line.startswith('#'):
                    symbols.append(line.upper())
        
        if not symbols:
            logger.warning(f"No symbols found in {file_path}. Using default ['V']")
            return ['V']
        
        logger.info(f"Loaded {len(symbols)} symbols from {file_path}: {symbols}")
        return symbols
        
    except Exception as e:
        logger.error(f"Error reading symbol list: {e}. Using default ['V']")
        return ['V']


async def main():
    """Main entry point."""
    redis_manager = None
    ingester = None
    app_config = ConfigHelper().config
    try:
        # Load Alpaca configuration
        alpaca_config = app_config.alpaca
        redis_config = app_config.redis

        # Create and connect Redis manager
        logger.info("Initializing Redis connection...")
        redis_manager = RedisManager(
            host=redis_config.hosts[0].host,
            port=redis_config.hosts[0].port,
            # password=redis_config.password.get_secret_value(),
            db=redis_config.database
        )
        await redis_manager.connect()
        logger.info("Redis connected successfully")
        
        # Read symbol list from config file
        symbols = read_symbol_list(alpaca_config.alpaca_subscribe_symbols_file)
        
        # Create ingester with file watching enabled
        ingester = AlpacaIngester(
            alpaca_config=alpaca_config,
            redis_manager=redis_manager,
            logger=logger,
            symbols=symbols,
            symbol_file=alpaca_config.alpaca_subscribe_symbols_file  # Enable file watching
        )
        
        # Run ingester
        logger.info("Starting Alpaca ingester...")
        await ingester.run()
            
    except KeyboardInterrupt:
        logger.info("Received interrupt signal, shutting down gracefully...")
        
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        return 1
        
    finally:
        # Cleanup with error handling
        logger.info("Cleaning up resources...")
        
        if ingester:
            try:
                await ingester.stop()
            except Exception as e:
                logger.warning(f"Error stopping ingester: {e}")
        
        if redis_manager:
            try:
                await redis_manager.close()
                logger.info("Redis connection closed")
            except Exception as e:
                logger.warning(f"Error closing Redis connection: {e}")
    
    return 0


if __name__ == "__main__":
    try:
        exit_code = asyncio.run(main())
        sys.exit(exit_code)
    except KeyboardInterrupt:
        logger.info("Shutdown complete")
        sys.exit(0)
