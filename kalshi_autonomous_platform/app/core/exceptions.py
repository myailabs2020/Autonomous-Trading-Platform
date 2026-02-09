class KalshiBaseException(Exception):
    """Base exception for all platform-related errors."""
    def __init__(self, message: str, context: dict = None):
        super().__init__(message)
        self.message = message
        self.context = context or {}

class ConfigurationError(KalshiBaseException):
    """Critical: App cannot start due to bad config."""
    pass

class ComponentInitializationError(KalshiBaseException):
    """Critical: A core component (Bus, DB) failed to start."""
    pass

class BusPublishError(KalshiBaseException):
    """Non-Critical: Failed to publish an event."""
    pass