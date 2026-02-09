import pytest
import asyncio
from app.core.bus import EventBus
from app.core.events import BaseEvent

class MockEvent(BaseEvent):
    event_type: str = "MOCK"

@pytest.mark.asyncio
async def test_bus_publish_subscribe():
    # 1. Setup
    bus = EventBus()
    received_events = []

    async def handler(event: BaseEvent):
        received_events.append(event)

    # 2. Execute
    bus.subscribe(MockEvent, handler)
    
    # Run bus in background
    task = asyncio.create_task(bus.run())
    
    await bus.publish(MockEvent())
    
    # Allow small window for processing
    await asyncio.sleep(0.01)
    
    # 3. Assert
    assert len(received_events) == 1
    assert received_events[0].event_type == "MOCK"
    assert bus.metrics["processed_count"] == 1
    
    # Cleanup
    task.cancel()