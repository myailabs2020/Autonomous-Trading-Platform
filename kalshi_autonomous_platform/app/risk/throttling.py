import time
import asyncio
from collections import defaultdict, deque
from typing import Optional
import redis.asyncio as redis
from app.core.logger import logger

# LUA SCRIPT: Distributed Sliding Window Rate Limiter
# Keys: {throttle:ticker}
# Args: {limit}, {window_ms}, {now_ms}
LUA_SLIDING_WINDOW = """
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

-- 1. Remove timestamps outside the window (older than now - window)
redis.call("ZREMRANGEBYSCORE", key, 0, now - window)

-- 2. Count current elements
local count = redis.call("ZCARD", key)

-- 3. Check limit
if count < limit then
    -- Add current timestamp
    redis.call("ZADD", key, now, now)
    -- Set expiry to clean up unused keys (window size + buffer)
    redis.call("EXPIRE", key, math.ceil(window/1000) + 5)
    return 1 -- Allowed
else
    return 0 -- Blocked
end
"""

class SignalRateLimiter:
    """
    Enterprise Rate Limiter for Trading Signals.
    
    Modes:
    1. Local (In-Memory): Zero latency, use for single-instance deployments.
    2. Distributed (Redis): Atomic sliding window, use for clustered deployments.
    
    Usage:
        limiter = SignalRateLimiter(max_rate=5, period=1.0)
        if not await limiter.allow("NFL-KC-BUF"):
            reject_signal()
    """
    def __init__(self, 
                 max_rate: int = 10, 
                 period: float = 1.0, 
                 redis_client: Optional[redis.Redis] = None):
        
        self.max_rate = max_rate
        self.period = period # Seconds
        self.redis = redis_client
        
        # Local State
        self._local_buckets = defaultdict(deque)
        
        # Distributed State
        self._lua_script = None
        if self.redis:
            self._lua_script = self.redis.register_script(LUA_SLIDING_WINDOW)

    async def allow(self, ticker: str) -> bool:
        """
        Check if signal is allowed. 
        Automatically selects Local or Redis backend based on initialization.
        """
        if self.redis:
            return await self._allow_distributed(ticker)
        else:
            return self._allow_local(ticker)

    def _allow_local(self, ticker: str) -> bool:
        """
        High-performance In-Memory check (Deque based).
        Latency: ~1-5 microseconds.
        """
        now = time.time()
        bucket = self._local_buckets[ticker]
        
        # Prune expired timestamps (Left = Oldest)
        while bucket and bucket[0] < now - self.period:
            bucket.popleft()
            
        if len(bucket) < self.max_rate:
            bucket.append(now)
            return True
            
        return False

    async def _allow_distributed(self, ticker: str) -> bool:
        """
        Atomic Redis check (Lua based).
        Latency: ~0.5 - 2 milliseconds (Network RTT).
        """
        try:
            now_ms = int(time.time() * 1000)
            window_ms = int(self.period * 1000)
            key = f"risk:throttle:{ticker}"
            
            # Returns 1 (Allowed) or 0 (Blocked)
            result = await self._lua_script(
                keys=[key],
                args=[self.max_rate, window_ms, now_ms]
            )
            return bool(result)
            
        except Exception as e:
            # FAIL OPEN Strategy:
            # If Redis throttling fails, we log and allow locally to prevent 
            # Risk/DB outages from halting all trading logic (unless strictly desired).
            # Ideally, we fallback to local limiting.
            logger.error("Distributed Throttle Error (Falling back to Local)", error=str(e))
            return self._allow_local(ticker)