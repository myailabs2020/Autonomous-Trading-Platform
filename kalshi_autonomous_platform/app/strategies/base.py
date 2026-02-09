# Abstract Base Class for Strategies
from abc import ABC, abstractmethod
from typing import Dict
from app.core.events import (
    OrderBookUpdateEvent, ExternalDataEvent, OrderFillEvent, 
    RiskRejectionEvent, SignalEvent
)
from app.core.logger import logger
from app.core.container import get_container

class BaseStrategy(ABC):
    """
    Abstract Base Class for all Trading Strategies.
    Provides common interface and access to the Event Bus.
    """
    def __init__(self, strategy_name: str):
        self.strategy_name = strategy_name
        self.bus = get_container().bus
        self.logger = logger.bind(strategy=strategy_name) # Contextual logger
        self.is_active = False # Can be toggled on/off

    async def start(self):
        """Called once on startup to activate the strategy."""
        self.logger.info("Strategy Started")
        self.is_active = True

    async def stop(self):
        """Called on shutdown to deactivate the strategy."""
        self.logger.info("Strategy Stopped")
        self.is_active = False

    @abstractmethod
    async def on_order_book_update(self, event: OrderBookUpdateEvent):
        """Called when a new order book update arrives."""
        pass

    @abstractmethod
    async def on_external_data(self, event: ExternalDataEvent):
        """Called when external data (e.g., odds) arrives."""
        pass

    @abstractmethod
    async def on_fill(self, event: OrderFillEvent):
        """Called when one of this strategy's orders gets filled."""
        pass

    @abstractmethod
    async def on_risk_rejection(self, event: RiskRejectionEvent):
        """Called when a signal from this strategy is rejected by Risk."""
        pass

    async def _emit_signal(self, 
                           ticker: str, 
                           side: str, 
                           action: str, 
                           count: int, 
                           price: int, 
                           rationale: str = ""):
        """
        Helper method for strategies to emit a SignalEvent.
        """
        if not self.is_active:
            self.logger.warning("Strategy not active, blocking signal.")
            return

        signal = SignalEvent(
            ticker=ticker,
            side=side,
            action=action,
            count=count,
            price=price,
            strategy_name=self.strategy_name,
            rationale=rationale
        )
        self.logger.info("Emitting Signal", ticker=ticker, action=action, count=count, price=price)
        await self.bus.publish(signal)