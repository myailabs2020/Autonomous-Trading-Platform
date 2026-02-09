import asyncio
import time
import os
import orjson
import aiofiles
from typing import Callable, Dict, List, Type, Awaitable
from collections import deque
from app.core.logger import logger, correlation_id_ctx
from app.core.events import BaseEvent
from app.core.exceptions import BusPublishError

SubscriptionHandler = Callable[[BaseEvent], Awaitable[None]]

class EventBus:
    """
    Enterprise-Grade Async Event Bus.
    Features: Priority Queueing, Bounded Concurrency, Dead Letter Queue, and Structured Concurrency.
    """
    def __init__(self):
        # OPTIMIZATION 1: Priority Queue
        # Events with lower priority int value (e.g., 1) are dequeued first.
        self._queue = asyncio.PriorityQueue(maxsize=10000)
        
        # OPTIMIZATION 2: Bounded Concurrency
        # Limit max concurrent processing tasks to prevent OOM/Thrashing
        self._concurrency_limit = asyncio.Semaphore(100)
        
        self._subscribers: Dict[Type[BaseEvent], List[SubscriptionHandler]] = {}
        self._is_running = False
        
        # Dead Letter Queue (Memory Buffer)
        self._dlq = deque(maxlen=1000)
        
        # Monitoring
        self._heartbeat_file = "/tmp/health_check"
        self._last_touch = 0.0
        self.metrics = {
            "processed": 0,
            "errors": 0,
            "dropped": 0,
            "dlq_size": 0,
            "latency_last_ms": 0.0
        }

    def subscribe(self, event_type: Type[BaseEvent], handler: SubscriptionHandler):
        """Register a handler for a specific event type."""
        if event_type not in self._subscribers:
            self._subscribers[event_type] = []
        self._subscribers[event_type].append(handler)
        logger.debug("Subscribed", event_type=event_type.__name__, handler=handler.__name__)

    async def publish(self, event: BaseEvent):
        """
        Publish an event to the Priority Queue.
        Raises BusPublishError if queue is full (Backpressure).
        """
        try:
            # Non-blocking check + timeout to detect severe backpressure
            # Note: put() blocks if queue is full
            await asyncio.wait_for(self._queue.put(event), timeout=0.5)
        except asyncio.TimeoutError:
            self.metrics["dropped"] += 1
            logger.error("BUS OVERLOAD: Dropping Event", event_type=event.event_type)
            raise BusPublishError("Event Bus Queue Full - System Overloaded")

    async def run(self):
        """Main Consumption Loop."""
        self._is_running = True
        logger.info("Event Bus Started (PriorityQueue + Semaphore + TaskGroup)")
        
        # Touch heartbeat on startup
        self._touch_heartbeat()

        while self._is_running:
            try:
                # 1. Get Event (Prioritized)
                event = await self._queue.get()
                
                # 2. Acquire Concurrency Permit (Block if system is too busy)
                # This ensures we don't spawn 10k tasks if 10k events arrive instantly
                await self._concurrency_limit.acquire()
                
                # 3. Spawn Processing Task (Fire and Forget)
                # We wrap it to ensure the semaphore is released eventually
                asyncio.create_task(self._process_wrapper(event))
                
                # 4. Liveness Check
                self._touch_heartbeat()
                
            except asyncio.CancelledError:
                logger.info("Bus Loop Cancelled")
                break
            except Exception as e:
                logger.critical("Bus Loop Error", error=str(e))
                # Prevent tight crash loop
                await asyncio.sleep(0.1)

    async def _process_wrapper(self, event: BaseEvent):
        """
        Wraps the event processing to handle Context, Metrics, and Semaphore release.
        """
        # Context Propagation: Set correlation_id for this independent task
        token = correlation_id_ctx.set(event.correlation_id)
        start_time = time.perf_counter()
        
        try:
            await self._process_event_safe(event)
        finally:
            # Metrics
            elapsed = (time.perf_counter() - start_time) * 1000
            self.metrics["processed"] += 1
            self.metrics["latency_last_ms"] = round(elapsed, 2)
            
            # Clean up
            correlation_id_ctx.reset(token)
            self._concurrency_limit.release() # Allow next event to process
            self._queue.task_done()

    async def _process_event_safe(self, event: BaseEvent):
        """
        Distributes event to subscribers using TaskGroup.
        """
        event_type = type(event)
        if event_type not in self._subscribers:
            return

        handlers = self._subscribers[event_type]
        
        try:
            # OPTIMIZATION 3: Structured Concurrency
            # Python 3.11 TaskGroup ensures all handlers finish (or fail) together
            async with asyncio.TaskGroup() as tg:
                for handler in handlers:
                    tg.create_task(self._exec_handler(handler, event))
                    
        except ExceptionGroup as eg:
            # Handle aggregated exceptions from multiple handlers
            for err in eg.exceptions:
                self._handle_processing_error(event, err)
        except Exception as e:
            self._handle_processing_error(event, e)

    async def _exec_handler(self, handler, event):
        """Executes a single handler with a strict timeout."""
        # 5 Second Timeout per handler prevents one bad strategy from hanging the specific task
        async with asyncio.timeout(5.0):
            await handler(event)

    def _handle_processing_error(self, event: BaseEvent, error: Exception):
        """Log error and add to Dead Letter Queue."""
        self.metrics["errors"] += 1
        logger.error("Handler Failed", 
                     event_type=event.event_type, 
                     error=str(error),
                     correlation_id=event.correlation_id)
        
        # Add to DLQ for audit
        self._dlq.append((event, str(error)))
        self.metrics["dlq_size"] = len(self._dlq)

    def _touch_heartbeat(self):
        """Updates health file for Docker HEALTHCHECK."""
        now = time.time()
        # Throttling I/O to once per second
        if now - self._last_touch > 1.0:
            try:
                # Use os.utime if file exists to save open/close overhead
                if os.path.exists(self._heartbeat_file):
                    os.utime(self._heartbeat_file, None)
                else:
                    with open(self._heartbeat_file, "w") as f:
                        f.write(str(now))
                self._last_touch = now
            except OSError:
                pass # Ignore FS errors (e.g., read-only FS in rare cases)

    async def flush_dlq(self):
        """
        OPTIMIZATION 4: Persistent DLQ.
        Writes failed events to disk on shutdown using aiofiles/orjson.
        """
        if not self._dlq:
            return

        try:
            log_dir = "logs/dlq"
            os.makedirs(log_dir, exist_ok=True)
            filename = f"{log_dir}/failures_{int(time.time())}.jsonl"
            
            logger.warning("Flushing DLQ to disk...", count=len(self._dlq), target=filename)
            
            async with aiofiles.open(filename, mode='a') as f:
                while self._dlq:
                    event, error_msg = self._dlq.popleft()
                    
                    # Construct record
                    record = {
                        "ts": time.time(),
                        "correlation_id": event.correlation_id,
                        "error": error_msg,
                        "event_payload": event.model_dump(mode='json')
                    }
                    
                    # High-perf write
                    await f.write(orjson.dumps(record).decode('utf-8') + "\n")
            
            logger.info("DLQ Flush Complete")
        except Exception as e:
            logger.error("Failed to flush DLQ", error=str(e))