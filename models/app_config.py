from pydantic import BaseModel, Field, SecretStr

PORT_DEFAULT_ORACLE = 1521
PORT_DEFAULT_SQL_SERVER = 1433
PORT_DEFAULT_MYSQL = 3306


class UserCredentials(BaseModel):
    user: str = Field(description="The username to use for authentication.")
    password: SecretStr = Field(description="The password to use for authentication.")

class HostPortConfig(BaseModel):
    host: str = Field(description="The hostname or address to connect to.")
    port: int = Field(description="The port to use.")

class BaseDatabaseConfig(HostPortConfig):
    """Common configuration for database connections."""
    user: str = Field(description="The username to use for authentication.")
    password: SecretStr = Field(description="The password to use for authentication.")

class DatabaseConfig(BaseDatabaseConfig):
    database: str = Field(
        description="The default database/schema to use for queries. This will always be used in queries, unless specified otherwise.")

class MySqlDatabaseConfig(DatabaseConfig):
    port: int = Field(PORT_DEFAULT_MYSQL, description=f"The port to use. {PORT_DEFAULT_MYSQL} by default.")

class AlpacaConfig(BaseModel):
    """Configuration for Alpaca WebSocket connection."""
    api_key: SecretStr = Field(description="The API key for Alpaca WebSocket connection.")
    api_secret: SecretStr = Field(description="The API secret for Alpaca WebSocket connection.")
    ws_url: str = Field('wss://stream.data.alpaca.markets/v2/iex', description="WebSocket URL for Alpaca data stream")
    alpaca_subscribe_symbols_file: str = Field(
        './config/subscribe_list.txt',
        description="Path to the file containing the list of symbols to subscribe to."
    )

class RedisConfig(BaseModel):
    """Configuration for Redis connection."""
    hosts: list[HostPortConfig] = Field(description="List of Redis hosts.")
    mode: str = Field('standalone', description="Connection mode: standalone, sentinel, or cluster.")
    service_name: str = Field('default', description="The name of the Redis Sentinel service.")
    database: int = Field(0, description="The Redis database number to connect to.")
    password: SecretStr = Field(description="The password to use for authentication.")


class AppConfig(BaseModel):
    mysql_connection: MySqlDatabaseConfig = Field(description="Configuration for mysql server.")
    alpaca: AlpacaConfig = Field(description="Configuration for Alpaca WebSocket connection.")
    redis: RedisConfig = Field(description="Configuration for Redis connection.")