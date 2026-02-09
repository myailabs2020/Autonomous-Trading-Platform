import redis.asyncio as redis
from typing import Tuple
from app.risk.checks.base import BaseRiskCheck
from app.core.events import SignalEvent
from app.config.settings import settings
from app.core.logger import logger

# LUA SCRIPT: Check Limit AND Reserve Capacity
# Keys: {risk:pos:ticker}, {risk:pending:ticker}
# Args: {impact}, {limit}
# LUA: Check Ticker Limit AND Strategy Limit
LUA_HIERARCHICAL_RESERVE = """
local ticker_pos_key = KEYS[1]
local ticker_pending_key = KEYS[2]
local strat_pos_key = KEYS[3]
local strat_pending_key = KEYS[4]

local impact = tonumber(ARGV[1])
local ticker_limit = tonumber(ARGV[2])
local strat_limit = tonumber(ARGV[3])

-- 1. Check Ticker Totals
local t_pos = tonumber(redis.call("GET", ticker_pos_key) or "0")
local t_pend = tonumber(redis.call("GET", ticker_pending_key) or "0")
if math.abs(t_pos + t_pend + impact) > ticker_limit then
    return {0, "Ticker Limit"}
end

-- 2. Check Strategy Totals
local s_pos = tonumber(redis.call("GET", strat_pos_key) or "0")
local s_pend = tonumber(redis.call("GET", strat_pending_key) or "0")
if math.abs(s_pos + s_pend + impact) > strat_limit then
    return {0, "Strategy Limit"}
end

-- 3. Reserve Both
redis.call("INCRBY", ticker_pending_key, impact)
redis.call("EXPIRE", ticker_pending_key, 60)
redis.call("INCRBY", strat_pending_key, impact)
redis.call("EXPIRE", strat_pending_key, 60)

return {1, "OK"}
"""

class CapitalCheck(BaseRiskCheck):
    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client
        self._reserve_script = self.redis.register_script(LUA_RESERVE_SCRIPT)
        self.shadow_mode = False

    async def validate(self, signal: SignalEvent) -> Tuple[bool, str]:
        try:
            # Keys
            t_pos = f"risk:pos:{signal.ticker}"
            t_pend = f"risk:pending:{signal.ticker}"
            s_pos = f"risk:pos:strat:{signal.strategy_name}"
            s_pend = f"risk:pending:strat:{signal.strategy_name}"
            
            # Limits (Could be dynamic, simplified here)
            # Strategy limit usually lower than global ticker limit
            strat_limit = 100 
            ticker_limit = settings.RISK_MAX_POSITION_LIMIT
            
            impact = signal.count if signal.action == "buy" else -signal.count
            
            result = await self._script(
                keys=[t_pos, t_pend, s_pos, s_pend],
                args=[impact, ticker_limit, strat_limit]
            )
            
            if not result[0]:
                return False, f"Capital Limit Reached ({result[1]})"
            
            return True, ""
            
        except Exception as e:
            logger.error("Capital Check Error", error=str(e))
            return False, "System Error"

    async def rollback(self, ticker: str, action: str, count: int):
        """Called when order is rejected/cancelled to free up pending"""
        impact = count if action == "buy" else -count
        key = f"risk:pending:{ticker}"
        # Decrement the pending amount
        await self.redis.incrby(key, -impact)

    async def commit(self, ticker: str, side: str, count: int):
        """Called on FILL. Move from Pending -> Actual"""
        # Note: logic depends on how 'side' maps to 'action'.
        # Assuming simple Buy/Sell for V1.
        # This reduces Pending and Increases Actual by same amount.
        # The net exposure remains constant, but bucket shifts.
        pass # Implemented in PnLMonitor for simplicity or here