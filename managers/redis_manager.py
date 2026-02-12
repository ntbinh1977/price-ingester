import redis.asyncio as redis
from typing import Optional, List, Dict


class RedisManager:
    """Simple async Redis manager for standalone host mode."""
    
    def __init__(
        self,
        host: str = "localhost",
        port: int = 6379,
        password: Optional[str] = None,
        db: int = 0,
        decode_responses: bool = True,
        **kwargs
    ):
        """
        Initialize Redis manager.
        
        Args:
            host: Redis host
            port: Redis port
            password: Redis password
            db: Database number
            decode_responses: Whether to decode responses
            **kwargs: Additional Redis client arguments
        """
        self.host = host
        self.port = port
        self.password = password
        self.db = db
        self.decode_responses = decode_responses
        self.kwargs = kwargs
        self.client: redis.Redis
    
    async def connect(self):
        """Connect to Redis instance."""
        self.client: redis.Redis = redis.Redis(
            host=self.host,
            port=self.port,
            password=self.password,
            db=self.db,
            decode_responses=self.decode_responses,
            **self.kwargs
        )
    
    # ---------------------------------------------------------
    # STRING
    # ---------------------------------------------------------
    async def set_string(self, key: str, value: str, expire: Optional[int] = None) -> bool:
        """Set a string value with optional expiration."""
        return await self.client.set(key, value, ex=expire)

    async def get_string(self, key: str) -> Optional[str]:
        """Get a string value."""
        return await self.client.get(key)

    # ---------------------------------------------------------
    # HASH
    # ---------------------------------------------------------
    async def hash_set(self, key: str, mapping: Dict[str, str], expire: Optional[int] = 43200) -> int:
        """
        Set multiple hash fields. Returns number of fields added.
        
        Args:
            key: Hash key name
            mapping: Dictionary of field-value pairs
            expire: Expiration in seconds (default: 43200 = 12 hours)
        """
        result = await self.client.hset(key, mapping=mapping)
        if expire:
            await self.client.expire(key, expire)
        return result

    async def hash_get(self, key: str, field: str) -> Optional[str]:
        """Get a single hash field value."""
        return await self.client.hget(key, field)

    async def hash_getall(self, key: str) -> Dict[str, str]:
        """Get all fields and values in a hash."""
        return await self.client.hgetall(key)

    # ---------------------------------------------------------
    # LIST
    # ---------------------------------------------------------
    async def list_push(self, key: str, *values: str) -> int:
        """Push values to the right of a list. Returns length after push."""
        return await self.client.rpush(key, *values)

    async def list_pop(self, key: str) -> Optional[str]:
        """Pop a value from the left of a list."""
        return await self.client.lpop(key)

    async def list_range(self, key: str, start: int = 0, end: int = -1) -> List[str]:
        """Get a range of elements from a list."""
        return await self.client.lrange(key, start, end)

    # ---------------------------------------------------------
    # SET
    # ---------------------------------------------------------
    async def set_add(self, key: str, *values: str) -> int:
        """Add members to a set. Returns number of elements added."""
        return await self.client.sadd(key, *values)

    async def set_members(self, key: str) -> set:
        """Get all members of a set."""
        return await self.client.smembers(key)

    # ---------------------------------------------------------
    # TIMESERIES (RedisTimeSeries module)
    # ---------------------------------------------------------
    async def ts_create(self, key: str, retention: Optional[int] = 43200000, labels: Optional[Dict[str, str]] = None, duplicate_policy: str = "LAST"):
        """
        Create a TimeSeries key.
        
        Args:
            key: TimeSeries key name
            retention: Retention period in milliseconds (default: 43200000 = 12 hours)
            labels: Dictionary of label key-value pairs
            duplicate_policy: How to handle duplicates - BLOCK, FIRST, LAST, MIN, MAX, SUM (default: LAST)
        """
        args = [key]
        if retention:
            args.extend(["RETENTION", retention])
        if duplicate_policy:
            args.extend(["DUPLICATE_POLICY", duplicate_policy])
        if labels:
            args.append("LABELS")
            for k, v in labels.items():
                args.extend([k, v])
        return await self.client.execute_command("TS.CREATE", *args)

    async def ts_add(self, key: str, timestamp: str = "*", value: float = 0.0, retention: Optional[int] = 43200000, on_duplicate: str = "LAST"):
        """
        Add a sample to a TimeSeries.
        
        Args:
            key: TimeSeries key name
            timestamp: Timestamp (* for auto, or milliseconds since epoch)
            value: Sample value
            retention: Retention period in milliseconds (default: 43200000 = 12 hours)
                      Used if the key doesn't exist yet (auto-creates)
            on_duplicate: How to handle duplicates - BLOCK, FIRST, LAST, MIN, MAX, SUM (default: LAST)
        """
        args = [key, timestamp, value]
        if retention:
            args.extend(["RETENTION", retention])
        if on_duplicate:
            args.extend(["ON_DUPLICATE", on_duplicate])
        return await self.client.execute_command("TS.ADD", *args)

    async def ts_range(self, key: str, from_ts: str = "-", to_ts: str = "+", filters: Optional[List[str]] = None):
        """Query a range from a TimeSeries."""
        if filters:
            return await self.client.execute_command("TS.MRANGE", from_ts, to_ts, "FILTER", *filters)
        return await self.client.execute_command("TS.RANGE", key, from_ts, to_ts)

    # ---------------------------------------------------------
    # CLEANUP
    # ---------------------------------------------------------
    async def close(self):
        """Close the Redis connection."""
        if self.client:
            await self.client.aclose()
