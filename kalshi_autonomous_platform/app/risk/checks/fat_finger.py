# Max Order Size Check
from typing import Tuple
from app.risk.checks.base import BaseRiskCheck
from app.core.events import SignalEvent
from app.config.settings import settings

class FatFingerCheck(BaseRiskCheck):
    def __init__(self):
        super().__init__()
        self.max_size = settings.RISK_MAX_ORDER_SIZE

    def update_config(self, updates: dict):
        if "RISK_MAX_ORDER_SIZE" in updates:
            self.max_size = updates["RISK_MAX_ORDER_SIZE"]
            
    async def validate(self, signal: SignalEvent) -> Tuple[bool, str]:
        if signal.count > self.max_size:
            return False, f"Size {signal.count} > Max {self.max_size}"
        return True, ""