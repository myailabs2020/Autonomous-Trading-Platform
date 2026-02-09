
#  Kalshi Autonomous Trading Platform (Enterprise Edition)

A high-frequency, event-driven algorithmic trading platform designed for **Kalshi Prediction Markets**. 

Built with an **Event Sourcing** architecture, this system is engineered for **low latency (<5ms internal tick-to-trade)**, **strict risk governance**, and **fault tolerance**. It supports both **Paper Trading** (with realistic latency simulation) and **Live Execution**.

---

##  Key Enterprise Features

###  Performance & Latency
*   **Core:** Built on `uvloop` (Node.js/Go-like speed) and `asyncio`.
*   **Serialization:** Uses `orjson` and `msgpack` for zero-copy serialization.
*   **Persistence:** High-throughput buffering using PostgreSQL `COPY` (bulk insert) and Redis Pipelines.
*   **Matching:** O(1) Price Bucket matching in the Paper Simulator.

###  Risk Governance ("The Shield")
*   **Atomic Checks:** Uses **Redis Lua Scripts** to prevent race conditions (TOCTOU) on capital limits.
*   **Fail-Closed:** Trading halts immediately if Market Data is stale or DBs are unreachable.
*   **Hierarchical Limits:** Enforces limits at both the **Strategy** and **Global Portfolio** levels.
*   **Kill Switch:** Auto-triggers on Max Daily Loss or abnormal volatility.

###  Intelligence & Connectivity
*   **Self-Healing Data:** WebSocket Supervisor with **Sequence Gap Detection** and Snapshot Recovery.
*   **Symbology:** Centralized mapping between External APIs (TheOddsAPI) and Kalshi Tickers.
*   **Execution:** Rate-limited Gateway (Token Bucket) with **Circuit Breakers** and **Idempotency** keys.
*   **Arb Ready:** Native support for ingesting external Odds/News feeds.

###  Observability
*   **Metrics:** Native **Prometheus** exporter (`/metrics`) tracking ticks, signals, and fills.
*   **Dashboards:** Pre-configured **Grafana** datasource.
*   **Alerting:** Async Webhook integration (Discord/Slack) for critical events.

---

##  System Architecture

The system follows a **Reactive Micro-Component** pattern:

```mermaid
graph TD
    WS[Kalshi WebSocket] -->|Ticks| GW[Data Gateway]
    REST[Kalshi REST] -->|Snapshots| GW
    EXT[TheOddsAPI] -->|Odds| EXT_GW[External Gateway]
    
    GW -->|OrderBookUpdate| BUS((Event Bus))
    EXT_GW -->|ExternalData| BUS
    
    BUS -->|Events| STRAT[Strategy Engine]
    BUS -->|Events| DB[(TimescaleDB)]
    
    STRAT -->|Signal| BUS
    BUS -->|Signal| RISK[Risk Engine]
    
    RISK -->|Atomic Check| REDIS[(Redis)]
    RISK -->|OrderRequest| BUS
    
    BUS -->|OrderRequest| OMS[Order Management]
    OMS -->|Exec| EXEC[Execution Gateway]
    EXEC -->|API| KALSHI((Kalshi Exchange))
```

---

##  Installation & Setup

### Prerequisites
*   **Docker & Docker Compose** (Recommended)
*   **Python 3.11+** (If running locally)
*   **Kalshi API Keys** (Apply at [Kalshi Developer](https://kalshi.com/docs))

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/kalshi-autonomous-platform.git
cd kalshi-autonomous-platform
```

### 2. Configure Environment
Create a `.env` file in the root directory:

```bash
cp .env.example .env
```

Edit `.env` with your credentials:
```ini
# App Config
APP_ENV=production
TRADING_MODE=PAPER  # "PAPER" or "LIVE"
LOG_LEVEL=INFO

# Kalshi Credentials
KALSHI_API_KEY=your_email@example.com
KALSHI_API_SECRET=your_password

# External Data (Optional)
THE_ODDS_API_KEY=your_odds_api_key

# Risk Limits
RISK_MAX_DAILY_LOSS=500
RISK_MAX_ORDER_SIZE=50
RISK_MAX_POSITION_LIMIT=1000

# Infrastructure
REDIS_HOST=redis
DB_HOST=timescaledb
```

### 3. Run with Docker (Production Mode)
This spins up the Bot, Redis, TimescaleDB, Prometheus, and Grafana.

```bash
cd deploy
docker-compose up -d --build
```

View logs:
```bash
docker-compose logs -f kalshi-core
```

---

##  Monitoring & Dashboards

Once Docker is running, access the observability stack:

| Service | URL | Default Creds | Description |
| :--- | :--- | :--- | :--- |
| **Grafana** | `http://localhost:3000` | `admin` / `admin` | Visual dashboards of PnL, Latency, and Signals. |
| **Prometheus** | `http://localhost:9090` | N/A | Raw metrics query engine. |
| **Bot Admin** | `http://localhost:8000` | N/A | `/metrics` endpoint and `/health` probe. |

---

##  Local Development

If you want to develop strategies without Docker:

1.  **Install Dependencies:**
    ```bash
    pip install -e .[dev]
    ```

2.  **Start Infrastructure Only:**
    ```bash
    cd deploy
    docker-compose up -d redis timescaledb
    ```

3.  **Run the Bot:**
    *   Ensure `.env` points `REDIS_HOST` to `localhost`.
    ```bash
    python app/main.py
    ```

4.  **Run Tests:**
    ```bash
    pytest tests/
    ```

---

##  Project Structure

```text
app/
├── config/             # Pydantic Settings & Env handling
├── core/
│   ├── bus.py          # PriorityQueue Event Bus
│   ├── events.py       # Immutable Pydantic Event Models
│   ├── container.py    # Dependency Injection
│   ├── lifecycle.py    # Graceful Shutdown Manager
│   └── observability/  # Prometheus & Alerting
├── data/               # Persistence (Postgres COPY & Redis MsgPack)
├── execution/
│   ├── oms.py          # Order Management System
│   └── paper_sim.py    # Simulator with Latency & Fee logic
├── gateways/
│   ├── kalshi_rest.py  # Rate-limited REST Client
│   ├── kalshi_ws.py    # Self-healing WebSocket Supervisor
│   └── external/       # Third-party APIs (TheOddsAPI)
├── risk/
│   ├── engine.py       # Parallelized Risk Orchestrator
│   └── checks/         # Atomic Lua-based Risk Checks
└── strategies/         # Strategy Logic (Arb, Market Making)
```

---

##  Creating a New Strategy

1.  Create a file in `app/strategies/my_strategy.py`.
2.  Inherit from `BaseStrategy`.
3.  Implement the abstract methods.

```python
from app.strategies.base import BaseStrategy

class MyStrategy(BaseStrategy):
    async def on_order_book_update(self, event):
        # Your Alpha Logic Here
        if event.bids[0][0] < 50:
            await self.emit_signal(
                ticker=event.ticker, 
                action="buy", 
                side="yes", 
                count=1, 
                price=51
            )
```

4.  Register it in `app/main.py`.

---

##  Disclaimer

**Educational Use Only.**
This software is provided "as is", without warranty of any kind. Automated trading carries significant financial risk. The authors are not responsible for any financial losses incurred while using this software. Always test thoroughly in `PAPER` mode before risking real capital.

---

##  License

Distributed under the MIT License. See `LICENSE` for more information.