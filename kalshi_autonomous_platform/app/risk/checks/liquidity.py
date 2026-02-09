import time
from typing import Tuple
from app.risk.checks.base import BaseRiskCheck
from app.core.events import SignalEvent
from app.config.settings import settings
from app.data.storage import PersistenceLayer

class LiquidityCheck(BaseRiskCheck):
    """
    Validates Market Health.
    - Fails if data is STALE (> 5 seconds).
    - Fails if Spread is WIDE.
    """
    def __init__(self, persistence: PersistenceLayer):
        self.persistence = persistence
        self.MAX_STALENESS = 5.0 # Seconds

    async def validate(self, signal: SignalEvent) -> Tuple[bool, str]:
        # 1. Fetch from Redis
        market_state = await self.persistence.get_latest_price(signal.ticker)
        
        if not market_state:
            return False, "Market Data Unavailable"
        
        # 2. Check Staleness
        ts = market_state.get('ts', 0)
        age = time.time() - ts
        if age > self.MAX_STALENESS:
            return False, f"Market Data Stale ({age:.1f}s > {self.MAX_STALENESS}s)"
        
        # 3. Check Spread
        bid = market_state.get('bid', 0)
        ask = market_state.get('ask', 100) # Default wide if missing
        
        spread = ask - bid
        if spread > settings.RISK_MAX_SPREAD_CENTS:
            return False, f"Spread {spread}c > Max {settings.RISK_MAX_SPREAD_CENTS}c"
            
        return True, ""