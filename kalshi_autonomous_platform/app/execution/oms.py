import asyncio
import time
from typing import Dict, Literal
from app.config.settings import settings
from app.core.logger import logger
from app.core.events import (
    OrderRequestEvent, OrderCancelRequestEvent, OrderBookUpdateEvent, 
    OrderFillEvent, OrderRejectedEvent, OrderAcceptedEvent
)
from app.core.container import get_container
from app.execution.paper_sim import PaperTradingEngine
from app.gateways.execution import LiveExecutionGateway
from app.gateways.kalshi_rest import KalshiRestClient

class OrderManagementSystem:
    def __init__(self):
        self.bus = get_container().bus
        self.mode = "PAPER" # Default, override in start()
        
        # Engines
        self.paper_engine = PaperTradingEngine()
        self.live_gateway = None # Init later if needed
        
        # State: {order_id: OrderRequestEvent}
        self.orders: Dict[str, dict] = {} 

    async def start(self):
        # Determine Mode
        # Assuming settings has a TRADING_MODE field. 
        # If not, add it to settings.py or check env var.
        env_mode = getattr(settings, "TRADING_MODE", "PAPER").upper()
        self.mode = env_mode
        
        logger.info(f"OMS Starting in {self.mode} Mode")
        
        if self.mode == "LIVE":
            # Initialize Live Gateway
            # We need the shared REST client from main if possible, 
            # or create a new one. Ideally, pass it in via DI.
            # For this Phase, we instantiate a new one or use Container.
            rest = KalshiRestClient() # In prod, reuse the authenticated one
            self.live_gateway = LiveExecutionGateway(rest)

        # Subscriptions
        self.bus.subscribe(OrderRequestEvent, self.handle_order_request)
        self.bus.subscribe(OrderCancelRequestEvent, self.handle_cancel_request)
        
        # If Paper, Sim needs to see Market Data
        if self.mode == "PAPER":
            self.bus.subscribe(OrderBookUpdateEvent, self.paper_engine.handle_market_update)

        if self.mode == "LIVE":
            asyncio.create_task(self._reconciliation_daemon())


    async def _reconciliation_daemon(self):
        """
        Periodically polls API to detect Drift (Filled orders we missed via WS).
        """
        logger.info("Starting Reconciliation Daemon...")
        while True:
            try:
                await asyncio.sleep(10) # Run every 10 seconds
                
                # 1. Get Open Orders from Kalshi
                # Note: gateway needs a method get_orders()
                live_orders = await self.live_gateway.get_open_orders()
                live_ids = {o['client_order_id'] for o in live_orders} # Use client ID to match
                local_ids = set(self.orders.keys())
                
                # Case 1: Orphaned on Exchange (We forgot them / Crash loss)
                # Action: Cancel them to be safe
                orphans = live_ids - local_ids
                for oid in orphans:
                    logger.warning(f"Reconcile: Cancelling Orphan Order {oid}")
                    # We need the Kalshi ID to cancel, usually found in the live_orders object
                    kalshi_id = next(o['order_id'] for o in live_orders if o['client_order_id'] == oid)
                    await self.live_gateway.cancel_order(kalshi_id)

                # Case 2: Ghost in Machine (We think it's open, Exchange says no)
                # Action: Mark as Filled/Done
                ghosts = local_ids - live_ids
                for oid in ghosts:
                    status = await self._get_order_status(oid)
                    if status in ["OPEN", "SUBMITTING"]:
                        # Wait a bit if it's "SUBMITTING" (might be latency)
                        # If "OPEN" for > 10s and not on exchange, it's likely filled or canceled
                        logger.warning(f"Reconcile: Closing Ghost Order {oid}")
                        del self.orders[oid]
                        await self._delete_order(oid)
                    
            except Exception as e:
                logger.error("Reconciliation Failed", error=str(e))

    async def handle_order_request(self, event: OrderRequestEvent):
        logger.info("OMS Received Order", ticker=event.ticker, mode=self.mode)
        # 1. Update State to SUBMITTING (In-Flight)
        # This prevents a Cancel request from firing while we are establishing the order
        self.orders[event.correlation_id] = event
        await self._set_order_status(event.correlation_id, "SUBMITTING")
               
        now = time.time_ns()
        latency_us = (now - event.created_at_ns) / 1000
        
        if latency_us > 5000: # 5ms warning
            logger.warning("Slow Order Processing", latency_us=latency_us, ticker=event.ticker)
            
        try:
            if self.mode == "PAPER":
                await self.paper_engine.submit_order(event)
            else:
                # Live
                resp = await self.live_gateway.submit_order(event)
                # Parse response to get order_id and publish Accepted
                # In V1, we assume success if no exception
                await self.bus.publish(OrderAcceptedEvent(
                    order_id=resp.get("order", {}).get("order_id", "unknown"),
                    ticker=event.ticker,
                    correlation_id=event.correlation_id
                ))
                
        except Exception as e:
            logger.error("Order Submission Failed", error=str(e))
            await self.bus.publish(OrderRejectedEvent(
                order_id="new",
                ticker=event.ticker,
                reason=str(e),
                correlation_id=event.correlation_id
            ))

    async def handle_cancel_request(self, event: OrderCancelRequestEvent):
        if self.mode == "PAPER":
            await self.paper_engine.cancel_order(event.order_id)
        else:
            await self.live_gateway.cancel_order(event.order_id)