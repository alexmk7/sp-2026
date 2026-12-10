import json
import random
import time
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer

KAFKA_BROKER = "localhost:9092"
TOPIC = "telemetry"
DEVICE_IDS = ["sensor-1", "sensor-2", "sensor-3"]


def generate_telemetry() -> dict:
    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "device_id": random.choice(DEVICE_IDS),
        "temperature": round(random.uniform(10, 30), 2),
        "humidity": round(random.uniform(0, 100), 2),
        "voltage": round(random.uniform(0, 400), 2),
    }


def on_delivery(err: KafkaError | None, msg: Message):
    if err:
        print(f"Ошибка доставки: {err}")
    else:
        key = msg.key()
        if key:
            print(f"Доставлено: {key.decode()} -> партиция {msg.partition()}, offset {msg.offset()}")


def main(broker: str, topic: str):
    producer = Producer({"bootstrap.servers": broker})
    try:
        while True:
            telemetry = generate_telemetry()
            producer.produce(
                topic,
                key=telemetry["device_id"],
                value=json.dumps(telemetry),
                on_delivery=on_delivery,
            )
            producer.poll(0) 
            time.sleep(random.uniform(0.5, 3.0))
    except KeyboardInterrupt:
        print("Остановка…")
    finally:
        left = producer.flush(10)
        if left:
            print(f"Не доставлено сообщений: {left}")


if __name__ == "__main__":
    main(KAFKA_BROKER, TOPIC)