from datetime import timedelta

from quixstreams import Application
from quixstreams.dataframe.windows import Count, Max, Mean

app = Application(
    broker_address="localhost:9092",
    consumer_group="telemetry-quix",
    auto_offset_reset="earliest",
)

telemetry = app.topic("telemetry", value_deserializer="json")
alerts = app.topic("alerts", value_serializer="json")
avg_temp = app.topic("telemetry-avg", value_serializer="json")

sdf = app.dataframe(telemetry)

hot = sdf[sdf["temperature"] > 28]
hot = hot.apply(lambda t: {"device_id": t["device_id"],
                           "temperature": t["temperature"],
                           "reason": "перегрев"})
hot.to_topic(alerts)

windowed = (
    sdf.tumbling_window(timedelta(seconds=10))
       .agg(avg=Mean("temperature"), max=Max("temperature"), n=Count())
       .final()                       
)
windowed.to_topic(avg_temp)

if __name__ == "__main__":
    app.run()
