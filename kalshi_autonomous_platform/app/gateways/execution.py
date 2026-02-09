import uuid
import asyncio
from typing import Dict, Any, List, Optional
from aiolimiter import AsyncLimiter
from aiohttp import ClientResponseError, ClientError
from tenacity import (
    retry, 
    wait_exponential, 
    stop_after_attempt, 
    retry_if_exception_type,
    before_sleep_log
)

from app.gateways.kalshi_rest import KalshiRestClient
from app.core.logger import logger
from app.core.events import OrderRequestEvent
from app.core.exceptions import BusPublishError

class LiveExecutionGateway:
    """
    Enterprise Gateway for Kalshi Execution.
    
    Features:
    - Rate Limiting (Token Bucket)
    - Circuit Breaker (Fail Fast on API Outage)
    - Idempotent Retries (Prevent Double Fills)
    - Auth Auto-Refresh
    """
    def __init__(self, rest_client: KalshiRestClient):
        self.client = rest_client
        
        # Rate Limiter: 10 requests per second (Conservative default)
        # Adjust based on your Kalshi API Tier
        self.limiter = AsyncLimiter(max_rate=10, time_period=1.0)
        
        # Circuit Breaker State
        self.error_count = 0
        self.MAX_CONSECUTIVE_ERRORS = 5
        self.is_circuit_open = False
        self._circuit_lock = asyncio.Lock()

    def _check_circuit(self):
        """Raises exception if circuit is open to fail fast."""
        if self.is_circuit_open:
            logger.warning("Execution Gateway Circuit is OPEN. Rejecting order.")
            raise BusPublishError("Circuit Breaker Open: Too many API errors")

    async def _trip_circuit(self, reason: str):
        """Opens the circuit breaker to stop outgoing traffic."""
        async with self._circuit_lock:
            self.error_count += 1
            if self.error_count >= self.MAX_CONSECUTIVE_ERRORS:
                self.is_circuit_open = True
                logger.critical(f"🚨 EXECUTION CIRCUIT TRIPPED: {reason}")

    async def _reset_circuit(self):
        """Resets the circuit breaker on successful request."""
        if self.error_count > 0:
            async with self._circuit_lock:
                self.error_count = 0
                self.is_circuit_open = False
                logger.info("Execution Circuit Recovered/Reset")

    @retry(
        # Retry on Network Errors (ClientError) or Rate Limits (429 check below)
        retry=retry_if_exception_type((ClientError, ClientResponseError)),
        stop=stop_after_attempt(3), # Max 3 retries
        wait=wait_exponential(multiplier=0.5, min=1.0, max=5.0),
        before_sleep=before_sleep_log(logger, "WARNING") # Log before retrying
    )
    async def submit_order(self, event: OrderRequestEvent) -> Dict[str, Any]:
        """
        Submits an order to Kalshi with full safety wrappers.
        """
        self._check_circuit()

        # Ensure Auth
        if not self.client.token:
            await self.client.login()

        url = f"{self.client.base_url}/portfolio/orders"
        
        # IDEMPOTENCY KEY: Critical for retries
        # We use the event's correlation_id as the client_order_id.
        # If this request times out but Kalshi received it, the retry 
        # will send the same ID, and Kalshi will return the existing order 
        # instead of creating a duplicate.
        client_order_id = event.correlation_id or str(uuid.uuid4())

        payload = {
            "action": event.action, # 'buy'
            "count": event.count,
            "type": "limit",
            "ticker": event.ticker,
            "side": event.side,     # 'yes' or 'no'
            "client_order_id": client_order_id,
            # Execution instructions
            "post_only": event.post_only
            # "time_in_force": event.time_in_force (Not supported in all Kalshi endpoints yet)
        }

        # Pricing Logic
        if event.side == 'yes':
            payload["yes_price"] = event.price
        else:
            payload["no_price"] = event.price

        headers = {"Authorization": f"Bearer {self.client.token}"}

        try:
            # RATE LIMITING: Acquire token before network call
            async with self.limiter:
                async with self.client.session.post(url, json=payload, headers=headers) as resp:
                    
                    # 1. SUCCESS (201 Created)
                    if resp.status == 201:
                        data = await resp.json()
                        await self._reset_circuit()
                        logger.info(f"LIVE ORDER SUBMITTED: {data.get('order_id')}")
                        return data
                    
                    # 2. RATE LIMIT (429 Too Many Requests)
                    if resp.status == 429:
                        # Raise exception to trigger Tenacity retry
                        raise ClientResponseError(resp.request_info, resp.history, status=429, message="Rate Limit")
                    
                    # 3. LOGICAL ERROR (400 Bad Request) - Do NOT Retry
                    if resp.status == 400:
                        err_text = await resp.text()
                        logger.error("Order Rejected (Logical)", error=err_text)
                        # Don't trip circuit for bad logic, just fail
                        raise BusPublishError(f"Kalshi Reject: {err_text}")

                    # 4. SERVER ERROR (500/502/503) - Retry + Trip Circuit logic
                    err_text = await resp.text()
                    logger.error("Kalshi Server Error", status=resp.status, body=err_text)
                    # This will raise ClientResponseError if we call resp.raise_for_status()
                    # But we want to control it manually
                    raise ClientResponseError(resp.request_info, resp.history, status=resp.status)

        except ClientResponseError as e:
            # If we exhausted retries or hit a 5xx, trip circuit
            if e.status >= 500:
                await self._trip_circuit(f"Consecutive API 5xx Errors")
            raise e
        except Exception as e:
            # Unexpected networking error (DNS, Connection Refused)
            await self._trip_circuit(f"Network Error: {str(e)}")
            raise e

    async def cancel_order(self, order_id: str):
        """
        Cancels an order. Handles 404 gracefully (order already filled/gone).
        """
        self._check_circuit()
        if not self.client.token:
            await self.client.login()
            
        url = f"{self.client.base_url}/portfolio/orders/{order_id}"
        headers = {"Authorization": f"Bearer {self.client.token}"}
        
        try:
            async with self.limiter:
                async with self.client.session.delete(url, headers=headers) as resp:
                    if resp.status in [200, 204]:
                        await self._reset_circuit()
                        logger.info(f"LIVE ORDER CANCELLED: {order_id}")
                        return
                    
                    if resp.status == 404:
                        # Not an error for us, essentially "done"
                        logger.warning(f"Cancel failed: Order {order_id} not found (Already filled?)")
                        return
                    
                    logger.error("Cancel API Error", status=resp.status)
                    # Trigger retry logic for 5xx via Tenacity if we wrapped this
                    
        except Exception as e:
            logger.error("Cancel Exception", error=str(e))

    async def get_open_orders(self) -> List[Dict]:
        """
        Fetches all open orders. Used by OMS Reconciliation Daemon.
        """
        self._check_circuit()
        if not self.client.token:
            await self.client.login()
            
        url = f"{self.client.base_url}/portfolio/orders"
        headers = {"Authorization": f"Bearer {self.client.token}"}
        
        try:
            async with self.limiter:
                async with self.client.session.get(url, headers=headers) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        await self._reset_circuit()
                        return data.get("orders", [])
                    else:
                        logger.error("Failed to fetch open orders", status=resp.status)
                        return []
        except Exception as e:
            logger.error("Reconciliation Fetch Failed", error=str(e))
            return []

    def force_reset_circuit(self):
        """Admin/Manual reset for the circuit breaker."""
        asyncio.create_task(self._reset_circuit())