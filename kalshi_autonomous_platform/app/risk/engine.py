import asyncio
import json
import time
import redis.asyncio as redis
from typing import List, Tuple, Optional
from collections import deque, defaultdict

from app.config.settings import settings
from app.core.logger import logger
from app.core.container import get_container
from app.core.events import (
    SignalEvent, OrderRequestEvent, RiskRejectionEvent, 
    OrderFillEvent, KillSwitchEvent, OrderRejectedEvent
)
from app.data.storage import PersistenceLayer

# Risk Components
from app.risk.checks.base import BaseRiskCheck
from app.risk.checks.fat_finger import FatFingerCheck
from app.risk.checks.liquidity import LiquidityCheck
from app.risk.checks.capital import CapitalCheck
from app.risk.monitors.pnl import PnLMonitor

class SignalRateLimiter:
    """
    In-Memory Leaky Bucket to prevent strategy spam (DoS protection).
    """
    def __init__(self, max_rate: int = 10, period: float = 1.0):
        self.max_rate = max_rate
        self.period = period
        self.buckets = defaultdict(deque)

    def allow(self, ticker: str) -> bool:
        now = time.time()
        bucket = self.buckets[ticker]
        
        # Prune old
        while bucket and bucket[0] < now - self.period:
            bucket.popleft()
            
        if len(bucket) < self.max_rate:
            bucket.append(now)
            return True
        return False

class RiskEngine:
    """
    Enterprise Risk Management Orchestrator.
    
    Architecture:
    - Fail-Closed: If any system is down, trading stops.
    - Parallel I/O: Validates Capital and Liquidity concurrently.
    - Atomic Reservation: Uses Lua scripts to prevent race conditions.
    """
    def __init__(self):
        container = get_container()
        self.bus = container.bus
        self.settings = container.settings
        
        # Connections
        self.redis: Optional[redis.Redis] = None
        self.persistence: Optional[PersistenceLayer] = None
        
        # Logic Components
        self.static_checks: List[BaseRiskCheck] = []
        self.dynamic_checks: List[BaseRiskCheck] = []
        self.capital_check: Optional[CapitalCheck] = None
        self.pnl_monitor: Optional[PnLMonitor] = None
        
        # Protection Mechanisms
        self.limiter = SignalRateLimiter(max_rate=10)
        self.is_kill_switched = False
        
        # I/O Circuit Breaker State
        self.io_failures = 0
        self.io_circuit_open = False
        self.io_circuit_ts = 0.0
        self.MAX_IO_FAILURES = 5
        self.CIRCUIT_RESET_TIME = 30 # Seconds

    async def start(self):
        logger.info("🛡️ Risk Engine Starting (Enterprise Mode)...")
        
        # 1. Dedicated High-Speed Redis Connection
        self.redis = redis.Redis(
            host=settings.REDIS_HOST if hasattr(settings, 'REDIS_HOST') else "redis", 
            port=6379, 
            decode_responses=True,
            socket_timeout=1.0 # Fail fast
        )
        
        # 2. Persistence Layer (for Market Data)
        self.persistence = PersistenceLayer()
        await self.persistence.connect()
        
        # 3. Initialize Checks
        self.capital_check = CapitalCheck(self.redis) # Keep ref for rollback
        
        self.static_checks = [
            FatFingerCheck()
        ]
        self.dynamic_checks = [
            LiquidityCheck(self.persistence),
            self.capital_check
        ]
        
        # 4. Monitors
        self.pnl_monitor = PnLMonitor(self.redis)
        
        # 5. Subscriptions
        self.bus.subscribe(SignalEvent, self.handle_signal)
        self.bus.subscribe(OrderFillEvent, self.handle_fill)
        self.bus.subscribe(OrderRejectedEvent, self.handle_order_rejection)
        self.bus.subscribe(KillSwitchEvent, self.handle_kill_switch)
        
        # 6. Start Config Hot-Swap Daemon
        asyncio.create_task(self._config_listener_daemon())

    async def handle_signal(self, event: SignalEvent):
        """
        Main Validation Pipeline.
        """
        # 1. Global Safety Checks
        if self.is_kill_switched:
            await self._reject(event, "Global Kill Switch Active", "KillSwitch")
            return

        if self.io_circuit_open:
            # Attempt Reset?
            if time.time() - self.io_circuit_ts > self.CIRCUIT_RESET_TIME:
                logger.info("Attempting to close Risk Circuit Breaker...")
                self.io_circuit_open = False
                self.io_failures = 0
            else:
                await self._reject(event, "Risk Circuit Open (DB/Redis Issues)", "CircuitBreaker")
                return

        # 2. Throttling (Anti-Spam)
        if not self.limiter.allow(event.ticker):
            # Fail silently or log periodically to avoid log spam
            return

        # 3. Static Checks (CPU Bound - Sequential)
        for check in self.static_checks:
            try:
                passed, reason = await check.validate(event)
                if not passed:
                    # Shadow Mode logic
                    if getattr(check, 'shadow_mode', False):
                        logger.info(f"SHADOW REJECT: {reason}", check=check.__class__.__name__)
                    else:
                        await self._reject(event, reason, check.__class__.__name__)
                        return
            except Exception as e:
                logger.error("Static Check Crash", error=str(e))
                await self._reject(event, "System Error (Static)", "RiskEngine")
                return

        # 4. Dynamic Checks (I/O Bound - Parallel)
        # We run Liquidity and Capital checks at the same time
        try:
            results = await asyncio.gather(
                *[check.validate(event) for check in self.dynamic_checks],
                return_exceptions=True
            )
        except Exception as e:
            await self._handle_io_failure(str(e))
            await self._reject(event, "System Error (Gather)", "RiskEngine")
            return

        # 5. Evaluation & Rollback Logic
        failed_check_name = None
        fail_reason = None
        capital_reserved = False
        
        # Identify results (Assumption: CapitalCheck is index 1)
        # We iterate to find any failures
        for i, res in enumerate(results):
            check = self.dynamic_checks[i]
            
            # Handle Exception (Crash)
            if isinstance(res, Exception):
                await self._handle_io_failure(str(res))
                failed_check_name = check.__class__.__name__
                fail_reason = f"System Error in {failed_check_name}"
                break
            
            # Handle Validation Result
            passed, reason = res
            
            # Check if this was the Capital Check and it passed (Reserved)
            if check == self.capital_check and passed:
                capital_reserved = True
            
            if not passed:
                # Shadow Mode Check
                if getattr(check, 'shadow_mode', False):
                    logger.info(f"SHADOW REJECT: {reason}", check=check.__class__.__name__)
                    # Treat as pass, but be careful if Capital failed (no reservation made)
                    continue 
                else:
                    failed_check_name = check.__class__.__name__
                    fail_reason = reason
                    break

        # 6. Final Decision
        if failed_check_name:
            # ROLLBACK: If Capital was reserved but Liquidity failed, we must free the capital
            if capital_reserved:
                logger.info(f"Rolling back capital due to {failed_check_name} failure", ticker=event.ticker)
                await self.capital_check.rollback(event.ticker, event.action, event.count)
            
            await self._reject(event, fail_reason, failed_check_name)
            return

        # 7. Success - Reset Circuit & Publish
        self.io_failures = 0
        await self._approve(event)

    async def _approve(self, signal: SignalEvent):
        """Convert Signal to Order"""
        logger.info(f"Risk Approved: {signal.ticker} {signal.action} {signal.count}")
        order = OrderRequestEvent(
            ticker=signal.ticker,
            side=signal.side,
            action=signal.action,
            count=signal.count,
            price=signal.price,
            correlation_id=signal.correlation_id or signal.event_id,
            post_only=False # Can be mapped from Signal if needed
        )
        await self.bus.publish(order)

    async def _reject(self, signal: SignalEvent, reason: str, source: str):
        logger.warning(f"Risk Reject: {reason}", source=source, ticker=signal.ticker)
        await self.bus.publish(RiskRejectionEvent(
            signal_id=signal.event_id,
            ticker=signal.ticker,
            reason=reason,
            check_name=source,
            correlation_id=signal.correlation_id
        ))

    async def handle_order_rejection(self, event: OrderRejectedEvent):
        """
        Handles OMS Rejections (e.g., API Error).
        Must rollback the Capital Reservation that Risk Engine made.
        """
        # Note: We need ticker/action/count to rollback.
        # Ideally, we fetch this from a local cache key="risk:signal:{correlation_id}"
        # For V1, we log. Implementing full rollback requires state tracking or enriched events.
        
        # Simplistic Rollback if event has details (Phase 5 Strategies should ensure this)
        # logger.info("Handling Rejection Rollback", ticker=event.ticker)
        # await self.capital_check.rollback(event.ticker, ...)
        pass 

    async def _handle_io_failure(self, error: str):
        """Manages Circuit Breaker state"""
        self.io_failures += 1
        logger.error(f"Risk I/O Failure ({self.io_failures}/{self.MAX_IO_FAILURES})", error=error)
        
        if self.io_failures >= self.MAX_IO_FAILURES:
            self.io_circuit_open = True
            self.io_circuit_ts = time.time()
            logger.critical("🚨 RISK CIRCUIT BREAKER TRIPPED (I/O) 🚨")

    async def handle_fill(self, event: OrderFillEvent):
        """Updates PnL and commits Capital changes"""
        if self.pnl_monitor:
            await self.pnl_monitor.update(event)

    async def handle_kill_switch(self, event: KillSwitchEvent):
        self.is_kill_switched = True
        logger.critical(f"⛔ RISK ENGINE LOCKED: {event.reason} ⛔")

    async def _config_listener_daemon(self):
        """
        Hot-Swap Config Listener via Redis Pub/Sub.
        Allows changing limits without restart.
        """
        if not self.redis: return
        
        pubsub = self.redis.pubsub()
        await pubsub.subscribe("risk:config:updates")
        logger.info("Risk Config Listener Active")
        
        try:
            async for message in pubsub.listen():
                if message['type'] == 'message':
                    data = json.loads(message['data'])
                    logger.info("Applying Risk Config Update", updates=data)
                    
                    # Update internal settings object
                    for key, val in data.items():
                        if hasattr(self.settings, key):
                            setattr(self.settings, key, val)
                            
                    # Notify checks if they support updates
                    for check in self.static_checks + self.dynamic_checks:
                        if hasattr(check, 'update_config'):
                            check.update_config(data)
                            
        except Exception as e:
            logger.error("Config Listener Died", error=str(e))