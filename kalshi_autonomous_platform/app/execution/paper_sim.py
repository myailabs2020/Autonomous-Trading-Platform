import asyncio
from decimal import ROUND_HALF_UP, Decimal
import random
import uuid
from collections import defaultdict
from typing import Dict, List, Set
from app.core.logger import logger
from app.core.events import (
    OrderRejectedEvent, OrderRequestEvent, OrderFillEvent, OrderAcceptedEvent, 
    OrderBookUpdateEvent
)
from app.core.container import get_container

class PaperTradingEngine:
    """
    Enterprise Simulator.
    - O(1) Matching via Price Buckets.
    - Network Latency Simulation (Gamma Distribution).
    - Fee Calculation.
    """
    def __init__(self):
        self.bus = get_container().bus
        
        # O(1) Data Structures
        # {ticker: {'buy': {price: [Order]}, 'sell': {price: [Order]}}}
        self.order_book: Dict[str, Dict[str, Dict[int, List[OrderRequestEvent]]]] = defaultdict(
            lambda: {'buy': defaultdict(list), 'sell': defaultdict(list)}
        )
        
        # Fast Lookup for Cancellation
        self.order_map: Dict[str, OrderRequestEvent] = {}
        self.remaining_qty: Dict[str, int] = {}
        
        # Simulation Parameters
        self.latency_mean = 0.05  # 50ms
        self.latency_std = 0.01   # 10ms
        self.maker_fee = Decimal("0.00")
        self.taker_fee = Decimal("0.07")

    async def submit_order(self, event: OrderRequestEvent):
        # 1. Latency Sim
        await self._simulate_latency()

        # 2. OPTIMIZATION: Post-Only Check
        if event.post_only:
            market = self.market_state.get(event.ticker)
            if market:
                # If Buying, and Price >= Best Ask -> Would Fill -> REJECT
                if event.action == "buy" and market['ask'] > 0 and event.price >= market['ask']:
                    await self._emit_reject(event, "Post-Only: Price crosses spread")
                    return
                # If Selling, and Price <= Best Bid -> Would Fill -> REJECT
                if event.action == "sell" and market['bid'] > 0 and event.price <= market['bid']:
                    await self._emit_reject(event, "Post-Only: Price crosses spread")
                    return
                
        # 1. Simulate Outbound Network Latency
        await self._simulate_latency()
        
        # 2. Accept Order
        order_id = event.correlation_id or str(uuid.uuid4())
        
        # Store in O(1) structures
        self.order_map[order_id] = event
        self.remaining_qty[order_id] = event.count
        self.order_book[event.ticker][event.action][event.price].append(event)
        
        await self.bus.publish(OrderAcceptedEvent(
            order_id=order_id,
            ticker=event.ticker,
            correlation_id=event.correlation_id,
            client_order_id=event.correlation_id
        ))
        
        # 3. Check for Crossing (Taking Liquidity) immediately
        # This acts as a "Market Taker" check
        await self._check_match(event.ticker)

    async def _emit_reject(self, event, reason):
        logger.warning(f"PAPER REJECT: {reason}")
        await self.bus.publish(OrderRejectedEvent(
            order_id="rejected",
            ticker=event.ticker,
            reason=reason,
            correlation_id=event.correlation_id,
            request_timestamp=event.created_at_ns
        ))

    async def handle_market_update(self, event: OrderBookUpdateEvent):
        """
        Triggered when external market moves.
        This simulates "Maker" fills (our limit order sitting on book gets hit).
        """
        # We assume the event contains the BEST Bid/Ask.
        # In a full simulation, we'd need the full book, but Best B/A is sufficient 
        # to fill Limit orders that are now "in the money".
        
        best_bid = max(event.bids, key=lambda x: x[0])[0] if event.bids else 0
        best_ask = min(event.asks, key=lambda x: x[0])[0] if event.asks else 100
        
        # Pass these prices to matching logic
        await self._check_match(event.ticker, market_bid=best_bid, market_ask=best_ask)

    async def _check_match(self, ticker: str, market_bid: int = None, market_ask: int = None):
        """
        O(1) Matching Logic.
        Instead of iterating all orders, we only look at price levels that cross.
        """
        # --- BUY ORDERS ---
        # If we are Buying, we want Price >= Market Ask (Limit Buy)
        # Or if we represent the Bid, we get filled if Market Ask drops into us (Sim simplification)
        
        # Simple Logic: If I buy at 50, and market ask is 49, I fill at 49.
        if market_ask:
            buy_book = self.order_book[ticker]['buy']
            # We only check bucket prices >= market_ask
            # Since prices are small (1-99), we can iterate valid range quickly
            # Optimization: In real orderbook, we'd maintain a heap. 
            # For Kalshi (1-99), iterating 50-99 is tiny.
            
            prices_to_check = [p for p in buy_book.keys() if p >= market_ask]
            
            for p in prices_to_check:
                orders = buy_book[p]
                for order in list(orders): # Copy to allow removal
                     await self._execute_fill(order, fill_price=market_ask, is_maker=False)

        # --- SELL ORDERS ---
        if market_bid:
            sell_book = self.order_book[ticker]['sell']
            prices_to_check = [p for p in sell_book.keys() if p <= market_bid]
            
            for p in prices_to_check:
                orders = sell_book[p]
                for order in list(orders):
                     await self._execute_fill(order, fill_price=market_bid, is_maker=False)

    async def _execute_fill(self, order: OrderRequestEvent, fill_price: int, is_maker: bool):
        oid = order.correlation_id
        if oid not in self.remaining_qty: return
        
        qty = self.remaining_qty[oid]
        
        # Calculate Fee
        notional_value = (Decimal(fill_price) * Decimal(qty)) / Decimal(100)
        fee_rate = self.maker_fee if is_maker else self.taker_fee
        
        # Quantize to 2 decimal places (Standard USD rounding)
        fee = (notional_value * fee_rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        
        # Schedule Fill Event (Simulate Inbound Latency)
        # We use create_task so we don't block the loop
        asyncio.create_task(self._delayed_fill_publish(
            OrderFillEvent(
                order_id=oid,
                ticker=order.ticker,
                fill_price=fill_price,
                fill_count=qty,
                side=order.side,
                remaining_qty=0, # Assuming full fill for simplicity here
                fee=fee,
                correlation_id=order.correlation_id
            )
        ))
        
        # Cleanup
        del self.remaining_qty[oid]
        del self.order_map[oid]
        # Remove from bucket
        self.order_book[order.ticker][order.action][order.price].remove(order)

    async def _delayed_fill_publish(self, event: OrderFillEvent):
        await self._simulate_latency()
        logger.info(f"PAPER FILL: {event.ticker} @ {event.fill_price} (Fee: ${event.fee:.4f})")
        await self.bus.publish(event)

    async def _simulate_latency(self):
        # Gamma distribution for realistic "long tail" network lag
        delay = random.gammavariate(alpha=2.0, beta=self.latency_mean/2.0)
        await asyncio.sleep(delay)

    async def cancel_order(self, order_id: str):
        await self._simulate_latency()
        if order_id in self.order_map:
            order = self.order_map[order_id]
            # Remove from buckets
            self.order_book[order.ticker][order.action][order.price].remove(order)
            del self.order_map[order_id]
            del self.remaining_qty[order_id]
            logger.info(f"PAPER CANCEL: {order_id}")