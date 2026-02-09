import asyncio
import signal
from typing import List, Callable, Awaitable
from app.core.logger import logger

StartupHandler = Callable[[], Awaitable[None]]
ShutdownHandler = Callable[[], Awaitable[None]]

class LifecycleManager:
    """
    Manages the startup and shutdown sequence of the application.
    Ensures 'LIFO' (Last-In-First-Out) shutdown order.
    """
    def __init__(self):
        self._startup_handlers: List[StartupHandler] = []
        self._shutdown_handlers: List[ShutdownHandler] = []
        self.should_exit = asyncio.Event()

    def on_startup(self, handler: StartupHandler):
        self._startup_handlers.append(handler)

    def on_shutdown(self, handler: ShutdownHandler):
        # Prepend to ensure LIFO execution order
        self._shutdown_handlers.insert(0, handler)

    async def start(self):
        logger.info("Lifecycle: Executing Startup Tasks...")
        for handler in self._startup_handlers:
            try:
                await handler()
            except Exception as e:
                logger.critical("Startup Task Failed", error=str(e))
                raise e # Stop immediately if startup fails

    async def stop(self):
        logger.info("Lifecycle: Executing Shutdown Tasks...")
        for handler in self._shutdown_handlers:
            try:
                # Add a timeout to shutdown tasks so one hanging task doesn't freeze the exit
                async with asyncio.timeout(5.0):
                    await handler()
            except Exception as e:
                logger.error("Shutdown Task Failed", error=str(e))

    def install_signal_handlers(self):
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: self.should_exit.set())