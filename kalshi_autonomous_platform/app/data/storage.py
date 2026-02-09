import asyncio
import asyncpg
import redis.asyncio as redis
import msgpack
import time
from typing import List, Tuple, Optional
from tenacity import retry, wait_fixed, stop_after_attempt

from app.config.settings import settings
from app.core.logger import logger
from app.core.events import OrderBookUpdateEvent
from app.core.exceptions import ComponentInitializationError



# Add this Lua script string to the class
LUA_UPDATE_SCRIPT = """
local key = KEYS[1]
local new_seq = tonumber(ARGV[1])
local new_val = ARGV[2]

-- Get current sequence from a separate meta key
local seq_key = key .. ":seq"
local cur_seq = tonumber(redis.call("GET", seq_key) or "0")

if new_seq > cur_seq then
    redis.call("SET", key, new_val)
    redis.call("SET", seq_key, new_seq)
    redis.call("EXPIRE", key, 86400)
    redis.call("EXPIRE", seq_key, 86400)
    return 1 -- Updated
else
    return 0 -- Ignored (Stale)
end
"""

class PersistenceLayer:
    """
    Handles data persistence for High-Frequency Market Data.
    - Redis: Stores 'Current State' (Best Bid/Ask) via MsgPack (Binary).
    - TimescaleDB: Stores 'History' via asyncpg COPY (Batch).
    """
    def __init__(self):
        self.pg_pool: Optional[asyncpg.Pool] = None
        self.redis_client: Optional[redis.Redis] = None
        
        # Batching for SQL
        self._batch_buffer: List[tuple] = []
        self._batch_lock = asyncio.Lock()
        self._is_running = False
        
        # Safety: Prevent OOM if DB is slow. Drop data if buffer exceeds this.
        self._max_buffer_size = 50000 
        self._update_script = self.redis_client.register_script(LUA_UPDATE_SCRIPT)

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(2))
    async def connect(self):
        """Initialize connections with Retry Logic"""
        try:
            logger.info("Connecting to Persistence Layer...")
            
            # 1. Redis Connection (Connection Pool)
            self.redis_client = redis.Redis(
                host=settings.REDIS_HOST if hasattr(settings, 'REDIS_HOST') else "redis",
                port=6379,
                decode_responses=False, # False = Return bytes (needed for msgpack)
                max_connections=settings.DB_POOL_MAX_SIZE,
                socket_timeout=5.0
            )
            await self.redis_client.ping()

            # 2. Postgres Connection (Connection Pool)
            self.pg_pool = await asyncpg.create_pool(
                user="kalshi_user",
                password="kalshi_pass",
                database="kalshi_market_data",
                host=settings.DB_HOST if hasattr(settings, 'DB_HOST') else "timescaledb",
                min_size=settings.DB_POOL_MIN_SIZE,
                max_size=settings.DB_POOL_MAX_SIZE
            )
            
            logger.info("✅ Persistence Connected (Redis + TimescaleDB)")
            
            # Start Background Flusher
            self._is_running = True
            asyncio.create_task(self._flush_daemon())
            
        except Exception as e:
            logger.critical("Persistence Init Failed", error=str(e))
            raise ComponentInitializationError("Storage Layer Failed", context={"error": str(e)})

    async def close(self):
        """Graceful Shutdown"""
        logger.info("Closing Persistence Layer...")
        self._is_running = False
        
        # Final Flush of remaining data
        await self._flush_batch()
        
        if self.redis_client:
            await self.redis_client.close()
        if self.pg_pool:
            await self.pg_pool.close()

    async def handle_tick(self, event: OrderBookUpdateEvent):
        """
        Event Bus Handler for OrderBookUpdateEvent.
        """
        try:
            # --- 1. Redis: Hot State (MsgPack) ---
            # We calculate Best Bid/Ask to store as the "Current Price"
            # Logic: Best Bid is Max(Bids), Best Ask is Min(Asks)
            best_bid = max(event.bids, key=lambda x: x[0])[0] if event.bids else 0
            best_ask = min(event.asks, key=lambda x: x[0])[0] if event.asks else 0
            
            # Key: state:{ticker} -> Value: [ts, bid, ask] (Binary Packed)
            key = f"state:{event.ticker}"
            packed_data = msgpack.packb([event.timestamp, best_bid, best_ask])

            # ATOMIC UPDATE
            try:
                await self._update_script(
                    keys=[f"state:{event.ticker}"],
                    args=[event.seq, packed_data]
                )
            except Exception as e:
                logger.error("Redis Lua Error", error=str(e))
            
            async with self.redis_client.pipeline() as pipe:
                pipe.set(key, packed_data)
                # Expire in 24h (Self-cleaning)
                pipe.expire(key, 86400)
                await pipe.execute()

            # --- 2. SQL: Historical Buffer ---
            
            # Safety Check: Drop data if buffer is too full (protects container memory)
            if len(self._batch_buffer) >= self._max_buffer_size:
                logger.warning("Storage Buffer Full! Dropping tick.", ticker=event.ticker)
                return

            # Unpack the batched event into individual rows for SQL
            # Schema: (time, ticker, price, volume, side)
            async with self._batch_lock:
                # Process Bids
                for price, vol in event.bids:
                    self._batch_buffer.append((
                        event.timestamp, event.ticker, price, vol, 'yes'
                    ))
                # Process Asks
                for price, vol in event.asks:
                    self._batch_buffer.append((
                        event.timestamp, event.ticker, price, vol, 'no'
                    ))
                
        except Exception as e:
            logger.error("Tick Storage Error", error=str(e), ticker=event.ticker)

    async def _flush_daemon(self):
        """Background task to write batches to DB periodically"""
        while self._is_running:
            try:
                await asyncio.sleep(settings.DB_FLUSH_INTERVAL)
                await self._flush_batch()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Flush Daemon Error", error=str(e))

    async def _flush_batch(self):
        """Writes the in-memory buffer to TimescaleDB using COPY"""
        async with self._batch_lock:
            if not self._batch_buffer:
                return
            
            # Atomic Swap: Grab data and clear buffer immediately
            current_batch = self._batch_buffer
            self._batch_buffer = []

        count = len(current_batch)
        start_time = time.perf_counter()

        try:
            async with self.pg_pool.acquire() as conn:
                # COPY is 10x faster than INSERT
                # records must match columns list exactly
                await conn.copy_records_to_table(
                    'market_ticks',
                    records=current_batch,
                    columns=['time', 'ticker', 'price', 'volume', 'side']
                )
            
            duration = (time.perf_counter() - start_time) * 1000
            logger.debug("DB Flush Success", count=count, duration_ms=round(duration, 2))
            
        except Exception as e:
            logger.error("DB Batch Flush Failed", error=str(e), count=count)
            # In a strict auditing system, we would dump `current_batch` to a flat file here
            # to prevent data loss.

    async def get_latest_price(self, ticker: str) -> dict:
        """
        Helper for Strategies to get the absolute latest price from Redis.
        Returns: {'ts': float, 'bid': int, 'ask': int} or None
        """
        if not self.redis_client:
            return None
            
        try:
            data = await self.redis_client.get(f"state:{ticker}")
            if data:
                # Unpack binary
                ts, bid, ask = msgpack.unpackb(data)
                return {"ts": ts, "bid": bid, "ask": ask}
        except Exception as e:
            logger.error("Redis Read Error", error=str(e))
        return None