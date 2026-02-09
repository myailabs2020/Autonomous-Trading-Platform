import aiohttp
import time
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from app.config.settings import settings
from app.core.logger import logger
from app.core.exceptions import ConfigurationError

class KalshiRestClient:
    def __init__(self):
        self.base_url = "https://trading-api.kalshi.com/trade-api/v2"
        self.session = None
        self.token = None
        self.member_id = None
        self.token_expiry = 0

    async def start(self):
        timeout = aiohttp.ClientTimeout(total=settings.HTTP_TIMEOUT)
        self.session = aiohttp.ClientSession(timeout=timeout)
        await self.login()

    @retry(
        retry=retry_if_exception_type(aiohttp.ClientError),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        stop=stop_after_attempt(5)
    )
    async def login(self):
        """Login with exponential backoff retry"""
        url = f"{self.base_url}/login"
        payload = {
            "email": settings.KALSHI_API_KEY,
            "password": settings.KALSHI_API_SECRET
        }
        
        async with self.session.post(url, json=payload) as resp:
            if resp.status != 200:
                text = await resp.text()
                raise ConfigurationError(f"Kalshi Login Failed: {resp.status} - {text}")
            
            data = await resp.json()
            self.token = data.get("token")
            self.member_id = data.get("member_id")
            # Assume 12 hour token life, refresh after 10 hours
            self.token_expiry = time.time() + (10 * 60 * 60)
            
            logger.info("✅ Kalshi REST Authenticated", member=self.member_id)

    async def get_active_markets(self, series_ticker: str) -> list[str]:
        """Fetch active market tickers for a sport/series"""
        # Ensure token is valid
        if time.time() > self.token_expiry:
            await self.login()

        url = f"{self.base_url}/markets"
        params = {"series_ticker": series_ticker, "status": "active"}
        headers = {"Authorization": f"Bearer {self.token}"}
        
        async with self.session.get(url, headers=headers, params=params) as resp:
            if resp.status == 200:
                data = await resp.json()
                markets = data.get("markets", [])
                return [m["ticker"] for m in markets]
            else:
                logger.error("Failed to fetch markets", status=resp.status)
                return []
            
    @retry(stop=stop_after_attempt(3), wait=wait_fixed(1))
    async def get_market_snapshot(self, ticker: str):
        """
        Fetches the full Order Book state.
        Used for Gap Recovery or Initial State.
        """
        if time.time() > self.token_expiry:
            await self.login()
            
        url = f"{self.base_url}/markets/{ticker}/orderbook"
        headers = {"Authorization": f"Bearer {self.token}"}
        
        async with self.session.get(url, headers=headers) as resp:
            if resp.status == 200:
                data = await resp.json()
                # Return normalized format matching WS event structure
                return data.get("orderbook", {})
            else:
                logger.error("Snapshot Fetch Failed", status=resp.status, ticker=ticker)
                return None

    async def stop(self):
        if self.session:
            await self.session.close()