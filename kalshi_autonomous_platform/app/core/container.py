from functools import lru_cache
from app.config.settings import Settings
from app.core.bus import EventBus
from app.core.exceptions import ComponentInitializationError
from app.core.logger import logger

class Container:
    """
    Dependency Injection Container.
    Manages the lifecycle of singletons.
    """
    def __init__(self):
        self._settings = None
        self._bus = None

    @property
    def settings(self) -> Settings:
        if not self._settings:
            try:
                self._settings = Settings()
            except Exception as e:
                # Re-raise as our domain exception
                raise ComponentInitializationError("Failed to load Settings", context={"error": str(e)})
        return self._settings

    @property
    def bus(self) -> EventBus:
        if not self._bus:
            self._bus = EventBus()
        return self._bus

# Global singleton instance of the container
# In tests, we can override this.
_container = Container()

def get_container() -> Container:
    return _container