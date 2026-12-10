import asyncio
from datetime import datetime

from faststream import FastStream, Logger
from faststream.kafka import KafkaBroker
from pydantic import BaseModel, Field


class Telemetry(BaseModel):
    timestamp: datetime
    device_id: str
    temperature: float = Field(ge=-50, le=150)
    humidity: float
    voltage: float


class Alert(BaseModel):
    device_id: str
    temperature: float
    reason: str


broker = KafkaBroker("localhost:9092")
app = FastStream(broker)


alerts = broker.publisher("alerts")


@broker.subscriber("telemetry", group_id="alerts-service")
async def check(t: Telemetry, logger: Logger) -> None:
    logger.info(f"{t.device_id}: {t.temperature}°C")
    if t.temperature > 28:
        alert = Alert(device_id=t.device_id, temperature=t.temperature, reason="перегрев")
        await alerts.publish(alert, key=t.device_id.encode())

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    loop.run_until_complete(app.start())
    loop.run_forever()