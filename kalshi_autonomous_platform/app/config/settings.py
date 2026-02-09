from typing import Literal
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import ValidationError

class Settings(BaseSettings):
    # App Info
    APP_NAME: str = "KalshiBot-Enterprise"
    APP_ENV: Literal["development", "production"] = "development"
    LOG_LEVEL: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Secrets (Loaded from .env)
    KALSHI_API_KEY: str
    KALSHI_API_SECRET: str
    
    # Risk Limits (Critical for Governance)
    MAX_DAILY_LOSS: int = 500
    MAX_POSITION_SIZE: int = 100
    KILL_SWITCH_ENABLED: bool = False

    # Database Tuning
    DB_POOL_MIN_SIZE: int = 5
    DB_POOL_MAX_SIZE: int = 20
    DB_BATCH_SIZE: int = 1000      # Flush after 1000 ticks
    DB_FLUSH_INTERVAL: float = 1.0 # Or every 1 second

    # API Tuning
    WS_RECONNECT_INTERVAL: int = 5
    HTTP_TIMEOUT: int = 10

    # Market Scope
    TARGET_MARKETS: list[str] = ["NFL", "NBA"] # Broad categories

    RISK_MAX_ORDER_SIZE: int = 50        # Max contracts per order
    RISK_MAX_DAILY_LOSS: int = 500       # Max USD loss per day
    RISK_MAX_POSITION_LIMIT: int = 500   # Max contracts per ticker
    RISK_MAX_SPREAD_CENTS: int = 5       # Max Bid/Ask spread to allow trading
    RISK_MIN_LIQUIDITY: int = 10         # Min contracts on book to trade against

    # Observability
    PROMETHEUS_PORT: int = 8000
    ALERT_WEBHOOK_URL: str = "" # Discord/Slack Webhook URL
    ALERT_ENABLED: bool = True
    
    # Tags for Metrics
    ENV_TAG: str = "prod"

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

# Singleton Instance
try:
    settings = Settings()
except ValidationError as e:
    print("❌ Configuration Error: Environment variables are invalid.")
    print(e)
    exit(1)