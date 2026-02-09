# Prometheus Metrics Registry
from prometheus_client import Counter, Gauge, Histogram, Summary
from app.core.events import (
    OrderFillEvent, OrderRejectedEvent, RiskRejectionEvent, 
    SignalEvent, OrderBookUpdateEvent
)
from app.core.container import get_container
from app.core.logger import logger

class MetricsManager:
    """
    Central Registry for Prometheus Metrics.
    Subscribes to Event Bus to auto-update counters.
    """
    def __init__(self):
        self.bus = get_container().bus
        
        # --- DEFINITIONS ---
        
        # 1. Market Data
        self.tick_counter = Counter(
            'kalshi_market_ticks_total', 
            'Total market data updates received',
            ['ticker']
        )
        self.tick_latency = Histogram(
            'kalshi_tick_latency_seconds',
            'Time from exchange timestamp to ingestion',
            ['ticker']
        )

        # 2. Strategy
        self.signal_counter = Counter(
            'kalshi_signals_generated_total',
            'Total signals emitted by strategy',
            ['strategy', 'ticker', 'action']
        )

        # 3. Risk
        self.risk_reject_counter = Counter(
            'kalshi_risk_rejections_total',
            'Signals blocked by risk engine',
            ['check', 'ticker']
        )

        # 4. Execution
        self.order_fill_counter = Counter(
            'kalshi_orders_filled_total',
            'Total orders filled',
            ['ticker', 'side']
        )
        self.fill_value_counter = Counter(
            'kalshi_fill_value_usd_total',
            'Total volume traded in USD',
            ['ticker']
        )

        # 5. System Health
        self.bus_queue_size = Gauge(
            'kalshi_bus_queue_size',
            'Current number of events in the Event Bus'
        )

    async def start(self):
        """Bind event listeners"""
        self.bus.subscribe(OrderBookUpdateEvent, self._on_tick)
        self.bus.subscribe(SignalEvent, self._on_signal)
        self.bus.subscribe(RiskRejectionEvent, self._on_risk_reject)
        self.bus.subscribe(OrderFillEvent, self._on_fill)
        logger.info("Metrics Manager Active")

    async def _on_tick(self, event: OrderBookUpdateEvent):
        self.tick_counter.labels(ticker=event.ticker).inc()
        # Calculate latency (Current Time - Feed Time)
        import time
        latency = time.time() - event.timestamp
        if latency > 0:
            self.tick_latency.labels(ticker=event.ticker).observe(latency)
        
        # Update Queue Gauge (Approximate)
        self.bus_queue_size.set(self.bus._queue.qsize())

    async def _on_signal(self, event: SignalEvent):
        self.signal_counter.labels(
            strategy=event.strategy_name, 
            ticker=event.ticker, 
            action=event.action
        ).inc()

    async def _on_risk_reject(self, event: RiskRejectionEvent):
        self.risk_reject_counter.labels(
            check=event.check_name, 
            ticker=event.ticker
        ).inc()

    async def _on_fill(self, event: OrderFillEvent):
        self.order_fill_counter.labels(
            ticker=event.ticker, 
            side=event.side
        ).inc()
        
        # Track Volume
        value = (event.fill_price * event.fill_count) / 100.0 # Convert cents to USD
        self.fill_value_counter.labels(ticker=event.ticker).inc(value)