# Lightweight HTTP Admin Server
from aiohttp import web
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from app.config.settings import settings
from app.core.logger import logger

async def metrics_handler(request):
    """Expose metrics for Prometheus scraping"""
    data = generate_latest()
    return web.Response(body=data, content_type=CONTENT_TYPE_LATEST)

async def health_handler(request):
    """Simple Liveness Probe"""
    return web.json_response({"status": "healthy", "version": "1.0.0"})

class AdminServer:
    def __init__(self):
        self.app = web.Application()
        self.app.router.add_get('/metrics', metrics_handler)
        self.app.router.add_get('/health', health_handler)
        self.runner = None
        self.site = None

    async def start(self):
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, '0.0.0.0', settings.PROMETHEUS_PORT)
        await self.site.start()
        logger.info(f"Admin Server running on port {settings.PROMETHEUS_PORT}")

    async def stop(self):
        if self.site:
            await self.site.stop()
        if self.runner:
            await self.runner.cleanup()