from pydantic import BaseModel, Field, ConfigDict
import time
import uuid
from functools import total_ordering
from typing import Any, Dict, List, Tuple
from typing import Optional, Literal


class BaseEvent(BaseModel):
    """
    Immutable base event with high-performance serialization.
    """
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    correlation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: float = Field(default_factory=time.time)
    event_type: str
    priority: int = Field(default=100) 

    def __lt__(self, other):
        # PriorityQueue uses < to sort
        return self.priority < other.priority

    def __eq__(self, other):
        return self.priority == other.priority

    # Optimization: Use a tuple for immutable hashing if needed
    model_config = ConfigDict(
        frozen=True,
        arbitrary_types_allowed=True,
        # Pydantic v2 optimization
        populate_by_name=True
    )

class SystemStartupEvent(BaseEvent):
    event_type: str = "SYSTEM_STARTUP"

class SystemShutdownEvent(BaseEvent):
    event_type: str = "SYSTEM_SHUTDOWN"

class TestEvent(BaseEvent):
    event_type: str = "TEST_EVENT"
    payload: str


class OrderBookUpdateEvent(BaseEvent):
    """
    Represents a batch of updates for a specific market.
    Drastically reduces Event Bus overhead compared to single ticks.
    """
    event_type: str = "OB_UPDATE"
    priority: int = 50
    
    ticker: str
    seq: int         # Sequence number for gap detection
    timestamp: float # Exchange timestamp
    
    # List of tuples: [(price, volume), ...]
    bids: List[Tuple[int, int]] = Field(default_factory=list)
    asks: List[Tuple[int, int]] = Field(default_factory=list)





class OrderRequestEvent(BaseEvent):
    """
    Strategy -> Risk -> OMS
    Request to place an order.
    """
    event_type: str = "ORDER_REQUEST"
    priority: int = 10 # High Priority
    
    ticker: str
    side: Literal["yes", "no"]
    action: Literal["buy", "sell"]
    count: int
    price: int # Limit price in cents (1-99)
    post_only: bool = False       # If True, fail if order matches immediately
    time_in_force: str = "GTC"    # GTC, IOC, GTD
    created_at_ns: int = Field(default_factory=time.time_ns) # High-precision start time

class OrderResultEvent(BaseEvent):
    """
    OMS -> Strategy
    Base class for order status updates.
    """
    order_id: str
    ticker: str
    client_order_id: Optional[str] = None
    request_timestamp: int = 0    # To calculate RTT

class OrderAcceptedEvent(OrderResultEvent):
    event_type: str = "ORDER_ACCEPTED"
    priority: int = 10

class OrderRejectedEvent(OrderResultEvent):
    event_type: str = "ORDER_REJECTED"
    reason: str
    priority: int = 10

class OrderFillEvent(OrderResultEvent):
    """
    Exchange/PaperSim -> OMS -> Strategy
    """
    event_type: str = "ORDER_FILL"
    priority: int = 1 # Critical
    
    fill_price: int
    fill_count: int
    side: str
    remaining_qty: int
    fee: float = 0.0

class OrderCancelRequestEvent(BaseEvent):
    event_type: str = "ORDER_CANCEL_REQUEST"
    priority: int = 5
    order_id: str

class SignalEvent(BaseEvent):
    """
    Strategy -> Risk Engine
    Raw trading signal before validation.
    """
    event_type: str = "SIGNAL"
    priority: int = 20 # Lower priority than Orders
    
    ticker: str
    side: Literal["yes", "no"]
    action: Literal["buy", "sell"]
    count: int
    price: int # Limit price in cents
    strategy_name: str
    rationale: str = ""

class RiskRejectionEvent(BaseEvent):
    """
    Risk Engine -> Strategy / Logger
    Notification that a signal was blocked.
    """
    event_type: str = "RISK_REJECTION"
    priority: int = 10
    
    signal_id: str
    ticker: str
    reason: str
    check_name: str

class KillSwitchEvent(BaseEvent):
    """
    Risk Engine -> ALL
    CRITICAL: Stop all trading immediately.
    """
    event_type: str = "KILL_SWITCH_TRIGGERED"
    priority: int = 0 # TOP PRIORITY
    reason: str

class ExternalDataEvent(BaseEvent):
    """
    Gateway -> Strategy
    Carries data from external APIs (e.g., Sports Odds, News).
    """
    event_type: str = "EXTERNAL_DATA"
    priority: int = 60 # Lower priority than market data
    
    source: str         # e.g., "TheOddsAPI", "ESPN"
    category: str       # e.g., "sport_odds", "news_injury"
    data: Dict[str, Any] # Raw or normalized data payload