import asyncio
import redis.asyncio as redis
from decimal import Decimal, InvalidOperation
from app.config.settings import settings
from app.core.events import OrderFillEvent, KillSwitchEvent
from app.core.logger import logger
from app.core.container import get_container


# Lua to Commit: Decrement Pending, Increment Actual
LUA_COMMIT_SCRIPT = """
local pos_key = KEYS[1]
local pending_key = KEYS[2]
local change = tonumber(ARGV[1])

redis.call("INCRBY", pos_key, change)
-- Decrease pending by the absolute amount (release reservation)
-- Note: Logic depends on exact reservation direction. 
-- Simplification: Remove the 'impact' from pending.
redis.call("INCRBY", pending_key, -change) 

return 1
"""

class PnLMonitor:
    """
    Tracks Real-time Exposure and Daily PnL.
    Triggers Kill Switch if limits are breached.
    """
    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client
        self._commit_script = self.redis.register_script(LUA_COMMIT_SCRIPT)
        self.bus = get_container().bus
        self.daily_loss = Decimal("0.00")
        self.kill_switch_active = False

    async def update(self, event: OrderFillEvent):
        if self.kill_switch_active: return

        try:
            pos_key = f"risk:pos:{event.ticker}"
            pending_key = f"risk:pending:{event.ticker}"
            
            # Determine change direction
            change = event.fill_count if event.side == 'yes' else -event.fill_count
            
            # Atomic Commit
            await self._commit_script(
                keys=[pos_key, pending_key],
                args=[change]
            )
            
            pnl_str = await self.redis.get("risk:stats:daily_pnl")
            if pnl_str:
                self.daily_loss = Decimal(pnl_str) * -1 # Assuming stored as signed value
                
                limit = Decimal(settings.RISK_MAX_DAILY_LOSS)
                if self.daily_loss > limit:
                    await self.trigger_kill_switch(f"Max Daily Loss Exceeded: -${self.daily_loss}")

        except Exception as e:
            logger.error("PnL Monitor Error", error=str(e))

    async def trigger_kill_switch(self, reason: str):
        if self.kill_switch_active:
            return
            
        self.kill_switch_active = True
        logger.critical(f"💀 KILL SWITCH TRIGGERED: {reason}")
        await self.bus.publish(KillSwitchEvent(reason=reason))