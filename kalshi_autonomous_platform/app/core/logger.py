import structlog
import contextvars
from app.config.settings import settings

# ContextVar to hold correlation_id across async boundaries
correlation_id_ctx = contextvars.ContextVar("correlation_id", default=None)

def add_correlation_id(_, __, event_dict):
    """Processor to inject correlation_id into every log line automatically."""
    cid = correlation_id_ctx.get()
    if cid:
        event_dict["correlation_id"] = cid
    return event_dict

def configure_logger():
    processors = [
        structlog.contextvars.merge_contextvars,
        add_correlation_id, 
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.dev.set_exc_info,
    ]

    if settings.APP_ENV == "production":
        # Optimization: Use orjson for faster JSON logging
        import orjson
        processors.append(structlog.processors.JSONRenderer(serializer=orjson.dumps))
    else:
        processors.append(structlog.dev.ConsoleRenderer())

    structlog.configure(
        processors=processors,
        logger_factory=structlog.PrintLoggerFactory(),
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(import_logging_level(settings.LOG_LEVEL), "level", 20)
        ),
        cache_logger_on_first_use=True,
    )

def import_logging_level(level_name: str):
    import logging
    return getattr(logging, level_name.upper())

configure_logger()
logger = structlog.get_logger()