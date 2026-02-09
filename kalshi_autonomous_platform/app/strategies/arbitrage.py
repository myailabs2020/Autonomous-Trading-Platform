# Example Arbitrage Strategy
import asyncio
from decimal import Decimal, InvalidOperation
from typing import Dict, Any, Optional

from app.strategies.base import BaseStrategy
from app.core.events import (
    OrderBookUpdateEvent, ExternalDataEvent, OrderFillEvent, 
    RiskRejectionEvent
)
from app.data.storage import PersistenceLayer # To get current Kalshi price
from app.core.container import get_container

class ArbitrageStrategy(BaseStrategy):
    """
    Simple strategy that looks for arbitrage opportunities between Kalshi
    and an external odds provider.
    """
    def __init__(self, strategy_name: str = "ArbitrageStrategy"):
        super().__init__(strategy_name)
        
        self.persistence: PersistenceLayer = get_container().persistence # Access shared
        
        # State: {kalshi_ticker: {kalshi_price_yes: int, kalshi_price_no: int, external_odds: Decimal}}
        self.market_data: Dict[str, Dict[str, Any]] = {}

    async def on_order_book_update(self, event: OrderBookUpdateEvent):
        """
        Updates internal market data with Kalshi's latest prices.
        """
        # Get Best Bid/Ask for 'yes' and 'no' contracts
        kalshi_price_yes = event.bids[0][0] if event.bids else None # Best Bid for YES
        kalshi_price_no = event.asks[0][0] if event.asks else None # Best Ask for NO (Inverse logic on Kalshi)

        if kalshi_price_yes is None or kalshi_price_no is None:
            return # Not enough data

        # Store latest prices
        if event.ticker not in self.market_data:
            self.market_data[event.ticker] = {}
        self.market_data[event.ticker]['kalshi_price_yes'] = kalshi_price_yes
        self.market_data[event.ticker]['kalshi_price_no'] = kalshi_price_no

        await self._check_arbitrage(event.ticker)

    async def on_external_data(self, event: ExternalDataEvent):
        """
        Updates internal market data with external odds.
        """
        if event.category == "sport_odds":
            # Extract relevant odds for "yes" side (e.g., team to win)
            # This is highly dependent on Odds API structure and Kalshi market mapping.
            
            # Example: Assume 'data' has a 'bookmakers' list, and we want 'draftkings' odds
            kalshi_ticker = event.correlation_id # Assuming we mapped this in gateway
            
            external_implied_prob_yes = None
            
            # Simplified parsing
            for bookmaker in event.data.get('bookmakers', []):
                if bookmaker['key'] == 'draftkings':
                    for outcome in bookmaker['markets'][0]['outcomes']: # Assuming H2H
                        if outcome['name'] == event.data['home_team']: # Map to 'yes'
                            external_implied_prob_yes = Decimal(1) / Decimal(str(outcome['price']))
                            break
                if external_implied_prob_yes: break

            if external_implied_prob_yes:
                if kalshi_ticker not in self.market_data:
                    self.market_data[kalshi_ticker] = {}
                self.market_data[kalshi_ticker]['external_odds_yes'] = external_implied_prob_yes

            await self._check_arbitrage(kalshi_ticker)

    async def _check_arbitrage(self, ticker: str):
        """
        Compares Kalshi prices to external odds for arbitrage.
        """
        data = self.market_data.get(ticker)
        if not data: return

        kalshi_yes = data.get('kalshi_price_yes')
        kalshi_no = data.get('kalshi_price_no')
        external_prob_yes = data.get('external_odds_yes')

        if None in [kalshi_yes, kalshi_no, external_prob_yes]:
            return # Not all data points available

        kalshi_yes_prob = Decimal(kalshi_yes) / Decimal(100)
        
        # Arbitrage Condition (Simplified)
        # If Kalshi 'Yes' is cheaper than external implied probability.
        # Example: External says 80% chance (price 80c), Kalshi is 70c (price 70c). BUY Kalshi Yes.
        
        # Threshold for arbitrage
        ARBITRAGE_THRESHOLD = Decimal("0.05") # 5 cents

        if external_prob_yes - kalshi_yes_prob > ARBITRAGE_THRESHOLD:
            # Opportunity: Buy Kalshi 'yes' (it's too cheap)
            self.logger.info("Arbitrage Opportunity: Buy YES", ticker=ticker, 
                             kalshi_yes=kalshi_yes_prob, external_yes=external_prob_yes)
            
            await self._emit_signal(
                ticker=ticker,
                side="yes",
                action="buy",
                count=10, # Example size
                price=kalshi_yes + 1, # Try to buy slightly above market for fill
                rationale="External odds higher than Kalshi YES"
            )
        
        elif kalshi_yes_prob - external_prob_yes > ARBITRAGE_THRESHOLD:
            # Opportunity: Sell Kalshi 'yes' (it's too expensive)
            self.logger.info("Arbitrage Opportunity: Sell YES", ticker=ticker, 
                             kalshi_yes=kalshi_yes_prob, external_yes=external_prob_yes)
            await self._emit_signal(
                ticker=ticker,
                side="yes",
                action="sell",
                count=10,
                price=kalshi_yes - 1,
                rationale="External odds lower than Kalshi YES"
            )

    async def on_fill(self, event: OrderFillEvent):
        self.logger.info("Order Filled!", oid=event.order_id, price=event.fill_price)
        # Update strategy's internal position tracking here
        # E.g., self.current_positions[event.ticker] += event.fill_count

    async def on_risk_rejection(self, event: RiskRejectionEvent):
        self.logger.warning("Signal Rejected by Risk", reason=event.reason, check=event.check_name)
        # Implement logic to retry, adjust parameters, or log for manual review