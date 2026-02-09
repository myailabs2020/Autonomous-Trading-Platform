import asyncio
import signal
import sys
import os

# 1. Performance Optimization: uvloop
try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except ImportError:
    pass

from app.config.settings import settings
from app.core.logger import logger
from app.core.container import get_container
from app.core.lifecycle import LifecycleManager
from app.core.events import SystemStartupEvent, SystemShutdownEvent

# --- Phase 2: Data & Connectivity ---
from app.data.storage import PersistenceLayer
from app.gateways.kalshi_rest import KalshiRestClient
from app.gateways.kalshi_ws import KalshiWebSocket

# --- Phase 3: Execution ---
from app.execution.oms import OrderManagementSystem

# --- Phase 4: Risk Governance ---
from app.risk.engine import RiskEngine

# --- Phase 5: Strategy & External Data ---
from app.strategies.arbitrage import ArbitrageStrategy
from app.gateways.external.odds_api import TheOddsAPIClient

# --- Phase 6: Observability ---
from app.core.observability.metrics import MetricsManager
from app.core.observability.alerting import AlertManager
from app.core.observability.server import AdminServer

async def main():
    """
    Main Entry Point for the Kalshi Autonomous Trading Platform.
    Orchestrates the startup and shutdown of all subsystems.
    """
    # 0. Initialize Infrastructure
    container = get_container()
    lifecycle = LifecycleManager()
    
    logger.info("🚀 Booting Platform...", env=settings.APP_ENV, mode=settings.TRADING_MODE)

    # --- 1. Instantiate Components ---
    
    # Observability (Eyes & Ears)
    metrics_manager = MetricsManager()
    alert_manager = AlertManager()
    admin_server = AdminServer()

    # Data Layer (Memory)
    persistence = PersistenceLayer()

    # Connectivity (Gateways)
    kalshi_rest = KalshiRestClient()
    kalshi_ws = KalshiWebSocket(kalshi_rest)
    odds_api = TheOddsAPIClient()

    # Logic Engines (Brain & Shield)
    risk_engine = RiskEngine()
    oms = OrderManagementSystem()
    
    # Strategies (Alpha)
    # In a real system, you might load these dynamically from a registry
    arbitrage_strat = ArbitrageStrategy()

    # --- 2. Register Lifecycle Hooks (Startup) ---
    # Order matters! Dependencies must start before dependents.

    # A. Observability (Start first to capture boot metrics)
    lifecycle.on_startup(metrics_manager.start)
    lifecycle.on_startup(alert_manager.start)
    lifecycle.on_startup(admin_server.start)

    # B. Event Bus (The Spine)
    lifecycle.on_startup(lambda: asyncio.create_task(container.bus.run()))

    # C. Persistence (DB/Redis) - Required by Risk/Strat
    lifecycle.on_startup(persistence.connect)

    # D. Gateways (Auth/External Data)
    lifecycle.on_startup(kalshi_rest.start)
    lifecycle.on_startup(odds_api.start)

    # E. Core Engines (Risk -> OMS)
    lifecycle.on_startup(risk_engine.start)
    lifecycle.on_startup(oms.start)

    # F. Strategies (Start logic)
    lifecycle.on_startup(arbitrage_strat.start)

    # G. Market Data Stream (Start last to ensure system is ready for ticks)
    # Run as a background task via create_task so it doesn't block startup
    lifecycle.on_startup(lambda: asyncio.create_task(kalshi_ws.run()))

    # H. Subscriptions & Wiring
    # Note: Most components subscribe to the bus in their own .start() methods.
    # However, we wire specific safety wrappers here if needed.
    # (e.g., Safe Strategy Handlers from Phase 5)
    from app.core.events import OrderBookUpdateEvent, ExternalDataEvent, OrderFillEvent, RiskRejectionEvent
    
    # Wire Strategy safely (Catches errors, prevents crash)
    container.bus.subscribe(OrderBookUpdateEvent, arbitrage_strat.handle_tick_safe)
    container.bus.subscribe(ExternalDataEvent, arbitrage_strat.handle_external_safe)
    container.bus.subscribe(OrderFillEvent, arbitrage_strat.on_fill)
    container.bus.subscribe(RiskRejectionEvent, arbitrage_strat.on_risk_rejection)

    # I. Broadcast Startup Event
    async def broadcast_startup():
        await asyncio.sleep(1) # Allow WS to connect
        await container.bus.publish(SystemStartupEvent())
        logger.info("✅ SYSTEM ONLINE: Waiting for Market Data...")
    
    lifecycle.on_startup(lambda: asyncio.create_task(broadcast_startup()))

    # --- 3. Register Lifecycle Hooks (Shutdown) ---
    # Reverse Order (LIFO) is handled automatically by LifecycleManager

    # Stop Ingestion
    lifecycle.on_shutdown(kalshi_ws.stop)
    lifecycle.on_shutdown(odds_api.stop)
    
    # Stop Logic
    lifecycle.on_shutdown(arbitrage_strat.stop)
    # Risk/OMS usually don't need explicit stop unless flushing state, handled by persistence close
    
    # Close Gateways
    lifecycle.on_shutdown(kalshi_rest.stop)
    
    # Close Persistence (Flush buffers)
    lifecycle.on_shutdown(persistence.close)
    
    # Stop Observability
    lifecycle.on_shutdown(admin_server.stop)
    lifecycle.on_shutdown(alert_manager.stop)
    
    # Stop Bus (Final Step)
    async def stop_bus():
        container.bus._is_running = False
        # Dump DLQ to disk
        if hasattr(container.bus, 'flush_dlq'):
            await container.bus.flush_dlq()
        
    lifecycle.on_shutdown(stop_bus)
    
    # Send Shutdown Alert
    async def send_shutdown_alert():
        await container.bus.publish(SystemShutdownEvent())
        await asyncio.sleep(0.5) # Allow alert manager to process it
    lifecycle.on_shutdown(send_shutdown_alert)

    # --- 4. Execution Loop ---
    
    # Install Signal Handlers (Ctrl+C, Docker Stop)
    lifecycle.install_signal_handlers()
    
    try:
        # Run Startup Sequence
        await lifecycle.start()
        
        # Block until signal received
        await lifecycle.should_exit.wait()
        
        logger.info("🛑 Shutdown Signal Received")
        
    except Exception as e:
        logger.critical("Fatal Runtime Error", error=str(e))
    finally:
        # Run Shutdown Sequence
        await lifecycle.stop()
        logger.info("👋 System Shutdown Complete")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # Handled inside main via lifecycle, but this catches early aborts
        pass