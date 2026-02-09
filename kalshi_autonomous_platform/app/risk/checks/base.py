# Abstract Base Class for Risk Checks
from abc import ABC, abstractmethod
from typing import Tuple
from app.core.events import SignalEvent

class BaseRiskCheck(ABC):
    def __init__(self):
        self.shadow_mode: bool = False # If True, log failure but return True
        
    @abstractmethod
    async def validate(self, signal: SignalEvent) -> Tuple[bool, str]:
        """
        Returns: (Passed: bool, Reason: str)
        """
        pass