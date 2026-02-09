# The-Odds-API Client
import asyncio
import aiohttp
import time
from typing import Dict, Any, List
from tenacity import retry, wait_fixed, stop_after_attempt, retry_if_exception_type

from app.config.settings import settings
from app.core.logger import logger
from app.core.events import ExternalDataEvent
from app.core.container import get_container
from app.core.exceptions import ComponentInitializationError

class TheOddsAPIClient:
    """
    Client for The-Odds-API.
    Fetches live sports odds and publishes them as ExternalDataEvent.
    """
    def __init__(self):
        self.api_key = os.getenv("THE_ODDS_API_KEY")
        self.base_url = "https://api.the-odds-api.com/v4/sports"
        self.session = None
        self.bus = get_container().bus
        self._polling_task = None
        self._is_running = False
        
        if not self.api_key:
            raise ComponentInitializationError("THE_ODDS_API_KEY not set")

    async def start(self):
        self.session = aiohttp.ClientSession()
        self._is_running = True
        logger.info("The-Odds-API Client Started. Polling...")
        self._polling_task = asyncio.create_task(self._poll_daemon())

    async def stop(self):
        self._is_running = False
        if self._polling_task:
            self._polling_task.cancel()
            try:
                await self._polling_task
            except asyncio.CancelledError:
                pass
        if self.session:
            await self.session.close()
        logger.info("The-Odds-API Client Stopped")

    @retry(stop=stop_after_attempt(5), wait=wait_fixed(10))
    async def _fetch_odds(self, sport_key: str = "americanfootball_nfl", regions: str = "us", markets: str = "h2h") -> List[Dict]:
        """Fetches odds for a given sport."""
        url = f"{self.base_url}/{sport_key}/odds"
        params = {
            "apiKey": self.api_key,
            "regions": regions,
            "markets": markets,
            "oddsFormat": "decimal",
            "dateFormat": "iso"
        }
        
        async with self.session.get(url, params=params, timeout=settings.HTTP_TIMEOUT) as resp:
            resp.raise_for_status() # Raises for 4xx/5xx
            data = await resp.json()
            return data

    async def _poll_daemon(self):
        """Background task to periodically fetch odds."""
        while self._is_running:
            try:
                # Polling Interval (e.g., every 60 seconds)
                await asyncio.sleep(60) 
                
                # Fetch NFL odds (example)
                odds_data = await self._fetch_odds("americanfootball_nfl")
                
                # Normalize and Publish
                for event_odds in odds_data:
                    # In a real system, you'd map odds_event.id to Kalshi ticker
                    # This requires a mapping table (e.g., "NFL-KC-BUF" -> "Kansas City Chiefs vs Buffalo Bills")
                    
                    # Example mapping (very basic)
                    home_team = event_odds['home_team']
                    away_team = event_odds['away_team']
                    kalshi_ticker = f"NFL-{home_team.split(' ')[-1].upper()}-{away_team.split(' ')[-1].upper()}" # Very crude
                    
                    event = ExternalDataEvent(
                        source="TheOddsAPI",
                        category="sport_odds",
                        correlation_id=kalshi_ticker, # Use Kalshi ticker as correlation ID
                        data=event_odds # Store raw for strategy to parse
                    )
                    await self.bus.publish(event)
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Odds Poller Failed", error=str(e))
                # Will retry due to Tenacity on _fetch_odds.