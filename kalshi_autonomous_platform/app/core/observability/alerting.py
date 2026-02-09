# Async Webhook Alerter
import aiohttp
import json
import asyncio
from app.config.settings import settings
from app.core.logger import logger
from app.core.events import KillSwitchEvent, RiskRejectionEvent, SystemShutdownEvent
from app.core.container import get_container

class AlertManager:
    """
    Async Webhook Alerter.
    Sends critical system events to external channels (Discord/Slack).
    """
    def __init__(self):
        self.bus = get_container().bus
        self.webhook_url = settings.ALERT_WEBHOOK_URL
        self.enabled = settings.ALERT_ENABLED and bool(self.webhook_url)
        self.session = None

    async def start(self):
        if self.enabled:
            self.session = aiohttp.ClientSession()
            self.bus.subscribe(KillSwitchEvent, self._on_kill_switch)
            self.bus.subscribe(SystemShutdownEvent, self._on_shutdown)
            # Optional: Alert on persistent risk rejections?
            logger.info("Alert Manager Active", target="Webhook")

    async def stop(self):
        if self.session:
            await self.session.close()

    async def _send_alert(self, title: str, message: str, color: int = 0xFF0000):
        """Sends a Discord-compatible embed payload"""
        if not self.enabled or not self.session:
            return

        payload = {
            "embeds": [{
                "title": title,
                "description": message,
                "color": color,
                "footer": {"text": f"Env: {settings.APP_ENV}"}
            }]
        }

        try:
            # Fire and forget (don't block the loop waiting for Discord)
            asyncio.create_task(self._post_async(payload))
        except Exception as e:
            logger.error("Failed to queue alert", error=str(e))

    async def _post_async(self, payload: dict):
        try:
            async with self.session.post(self.webhook_url, json=payload) as resp:
                if resp.status >= 400:
                    logger.error("Webhook Failed", status=resp.status)
        except Exception as e:
            logger.error("Webhook Network Error", error=str(e))

    async def _on_kill_switch(self, event: KillSwitchEvent):
        await self._send_alert(
            title="🚨 KILL SWITCH TRIGGERED 🚨",
            message=f"**Reason:** {event.reason}\n**Action:** Trading Halted.",
            color=0xFF0000 # Red
        )

    async def _on_shutdown(self, event: SystemShutdownEvent):
        await self._send_alert(
            title="System Shutdown",
            message="Bot is shutting down gracefully.",
            color=0xFFA500 # Orange
        )