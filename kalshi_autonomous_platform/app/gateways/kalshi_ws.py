import asyncio
import websockets
import orjson
import time
from typing import Dict, Set, List, Optional
from app.config.settings import settings
from app.core.logger import logger
from app.core.events import OrderBookUpdateEvent
from app.core.container import get_container

class KalshiWebSocket:
    """
    Enterprise WebSocket Gateway for Kalshi.
    Features:
    - Supervisor Loop (Auto-Reconnect)
    - TCP Keepalives (Dead Peer Detection)
    - Sequence Gap Detection
    - Snapshot Recovery with Delta Buffering (Data Integrity)
    - Dynamic Subscription Management
    """
    def __init__(self, rest_client):
        self.rest_client = rest_client
        self.url = "wss://trading-api.kalshi.com/trade-api/v2/ws"
        self.bus = get_container().bus
        self._shutdown_event = asyncio.Event()
        
        # State Tracking
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._active_subscriptions: Set[str] = set()
        self._last_seq: Dict[str, int] = {}
        
        # Recovery Mechanisms
        self._recovery_mode: Set[str] = set()  # Tickers currently fetching snapshots
        self._delta_buffer: Dict[str, List[dict]] = {} # Buffer for msgs during recovery

    async def run(self):
        """Main Supervisor Loop"""
        logger.info("Starting WebSocket Supervisor...")
        while not self._shutdown_event.is_set():
            try:
                await self._connect_and_listen()
            except asyncio.CancelledError:
                logger.info("WS Supervisor Cancelled")
                break
            except Exception as e:
                logger.error("WS Connection Lost", error=str(e))
                # Exponential backoff could go here, for now fixed
                await asyncio.sleep(settings.WS_RECONNECT_INTERVAL)

    async def subscribe(self, tickers: List[str]):
        """
        Public method to dynamically subscribe to new markets at runtime.
        """
        # Update local set so we resubscribe on reconnect
        new_tickers = [t for t in tickers if t not in self._active_subscriptions]
        if not new_tickers:
            return

        self._active_subscriptions.update(new_tickers)

        if self._ws and self._ws.open:
            try:
                msg = {
                    "id": int(time.time()),
                    "cmd": "subscribe",
                    "params": {
                        "channels": ["orderbook_delta"],
                        "market_tickers": new_tickers
                    },
                    "token": self.rest_client.token
                }
                await self._ws.send(orjson.dumps(msg).decode())
                logger.info("Subscribed to new markets", count=len(new_tickers))
            except Exception as e:
                logger.error("Failed to send subscription", error=str(e))

    async def _connect_and_listen(self):
        # 1. Ensure Valid Auth
        if not self.rest_client.token:
            await self.rest_client.login()

        # 2. Determine Initial Subscriptions
        # If empty, default to config, otherwise maintain state across reconnects
        if not self._active_subscriptions:
            # For V1, we might seed this from settings or an initial REST call
            self._active_subscriptions.update(["NFL-KC-BUF"]) 

        logger.info(f"Connecting to WS... Targets: {len(self._active_subscriptions)}")

        # 3. Connection with Aggressive Keepalives
        # ping_interval=20s sends a ping. If no pong in ping_timeout=10s, connection closes.
        async with websockets.connect(
            self.url,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
            max_size=10_000_000 # Allow large messages just in case
        ) as ws:
            self._ws = ws
            logger.info("✅ WS Connected (TCP Optimized)")
            
            # 4. Subscribe Command
            sub_msg = {
                "id": int(time.time()),
                "cmd": "subscribe",
                "params": {
                    "channels": ["orderbook_delta"],
                    "market_tickers": list(self._active_subscriptions)
                },
                "token": self.rest_client.token
            }
            await ws.send(orjson.dumps(sub_msg).decode())

            # 5. Message Processing Loop
            async for message in ws:
                if self._shutdown_event.is_set():
                    break
                await self._process_message(message)
        
        self._ws = None # Cleanup on exit

    async def _process_message(self, raw_msg: bytes):
        """
        Parses message, checks integrity, and handles routing.
        """
        try:
            # High-Performance Parse
            data = orjson.loads(raw_msg)
            
            msg_type = data.get("type")

            if msg_type == "orderbook_delta":
                await self._handle_orderbook_delta(data.get("msg", {}))
            
            elif msg_type == "error":
                logger.error("WS Received Error", payload=data)

        except Exception as e:
            logger.warning("WS Message Error", error=str(e))

    async def _handle_orderbook_delta(self, msg: dict):
        ticker = msg.get("market_ticker")
        seq = msg.get("seq", 0)

        # --- A. RECOVERY BUFFERING ---
        # If we are currently fetching a snapshot for this ticker,
        # buffer this delta to apply LATER.
        if ticker in self._recovery_mode:
            if ticker not in self._delta_buffer:
                self._delta_buffer[ticker] = []
            self._delta_buffer[ticker].append(msg)
            return

        # --- B. GAP DETECTION ---
        last_seq = self._last_seq.get(ticker, 0)
        
        # If we have seen this ticker before, and the sequence jumped > 1
        if last_seq != 0 and seq > last_seq + 1:
            logger.warning("🚨 SEQUENCE GAP DETECTED", ticker=ticker, expected=last_seq+1, got=seq)
            # Trigger Recovery
            self._recovery_mode.add(ticker)
            asyncio.create_task(self._recover_snapshot(ticker))
            return
        
        # --- C. NORMAL PROCESSING ---
        self._last_seq[ticker] = seq
        await self._publish_event(ticker, seq, msg)

    async def _publish_event(self, ticker: str, seq: int, msg: dict):
        """Constructs and publishes the Batched Event"""
        # Normalize Kalshi's "yes"/"no" structure to Bids/Asks
        # Assuming standard view: 
        # "yes" list = [price, volume]
        bids = msg.get("yes", [])
        asks = msg.get("no", [])

        if bids or asks:
            event = OrderBookUpdateEvent(
                ticker=ticker,
                seq=seq,
                timestamp=time.time(),
                # Convert list-of-lists to list-of-tuples for Pydantic/Immutability
                bids=[(p, v) for p, v in bids],
                asks=[(p, v) for p, v in asks]
            )
            await self.bus.publish(event)

    async def _recover_snapshot(self, ticker: str):
        """
        Self-Healing Logic:
        1. Fetch full snapshot via REST.
        2. Publish Snapshot.
        3. Replay buffered deltas that occurred during fetch.
        4. Resume normal processing.
        """
        try:
            logger.info("Initiating Snapshot Recovery", ticker=ticker)
            
            # 1. REST Call (may take 200-500ms)
            snapshot = await self.rest_client.get_market_snapshot(ticker)
            
            if not snapshot:
                logger.error("Snapshot Recovery Failed (No Data)", ticker=ticker)
                # Remove from mode to let next delta try again or fail
                self._recovery_mode.discard(ticker)
                return

            # Snapshot usually doesn't have a 'seq' in some APIs, or it represents 'latest'.
            # We assume the snapshot brings us to state 'X'.
            # Note: Kalshi API docs should be checked for Snapshot Sequence ID availability.
            # If unavailable, we assume snapshot is fresh and reset seq tracking.
            snap_seq = snapshot.get("seq", 0) 
            # If 0, we might need to reset last_seq to 0 to accept next delta blindly
            
            logger.info("Snapshot Received", ticker=ticker, seq=snap_seq)

            # 2. Publish Snapshot as a massive update
            await self._publish_event(ticker, snap_seq, snapshot)
            
            # 3. Replay Buffer
            # Apply any deltas that arrived via WS while we were waiting for HTTP
            if ticker in self._delta_buffer:
                buffered_msgs = self._delta_buffer[ticker]
                replayed_count = 0
                
                # Sort by sequence just in case
                buffered_msgs.sort(key=lambda x: x.get("seq", 0))
                
                for delta_msg in buffered_msgs:
                    delta_seq = delta_msg.get("seq", 0)
                    # Only apply if it's NEWER than the snapshot
                    if delta_seq > snap_seq:
                        await self._publish_event(ticker, delta_seq, delta_msg)
                        snap_seq = delta_seq # Advance local tracker
                        replayed_count += 1
                
                logger.info("Replayed Buffered Deltas", ticker=ticker, count=replayed_count)
                
                # Cleanup
                del self._delta_buffer[ticker]

            # 4. Update State & Exit Recovery
            self._last_seq[ticker] = snap_seq
            self._recovery_mode.discard(ticker)
            logger.info("✅ Recovery Complete - Resuming Realtime", ticker=ticker)

        except Exception as e:
            logger.error("Snapshot Recovery Exception", error=str(e), ticker=ticker)
            self._recovery_mode.discard(ticker)

    async def stop(self):
        logger.info("Stopping WebSocket Supervisor...")
        self._shutdown_event.set()
        if self._ws:
            await self._ws.close()