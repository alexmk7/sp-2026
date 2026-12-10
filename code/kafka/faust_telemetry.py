from datetime import timedelta

import faust


class Telemetry(faust.Record, serializer="json"):
    timestamp: str
    device_id: str
    temperature: float
    humidity: float
    voltage: float


class Alert(faust.Record, serializer="json"):
    device_id: str
    temperature: float
    reason: str


app = faust.App(
    "telemetry-faust",                 # = consumer group id
    broker="aiokafka://localhost:9092",
    store="memory://",                 # rocksdb://
    topic_partitions=3,
)

telemetry_topic = app.topic("telemetry", value_type=Telemetry)
alerts_topic = app.topic("alerts", value_type=Alert)

# Таблица = распределённый словарь с бэкапом в changelog-топике Kafka
avg_temp = app.Table(
    "avg_temp", default=lambda: {"sum": 0.0, "count": 0}
).tumbling(timedelta(seconds=10), expires=timedelta(minutes=10))


@app.agent(telemetry_topic)
async def process(stream):
    async for t in stream.group_by(Telemetry.device_id):
        if t.temperature > 28:
            alert = Alert(device_id=t.device_id, temperature=t.temperature, reason="перегрев")
            await alerts_topic.send(key=t.device_id, value=alert)
        w = avg_temp[t.device_id].value()
        avg_temp[t.device_id] = {"sum": w["sum"] + t.temperature, "count": w["count"] + 1}
        yield t


@app.page("/avg/{device_id}/")
@app.table_route(table=avg_temp, match_info="device_id")
async def get_avg(web, request, device_id):
    w = avg_temp[device_id].now()
    return web.json({"device_id": device_id,
                     "avg": w["sum"] / w["count"] if w["count"] else None})


if __name__ == "__main__":
    app.main()                          # python faust_app.py worker -l info
