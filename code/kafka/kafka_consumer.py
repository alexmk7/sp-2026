

import json

from confluent_kafka import Consumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "telemetry"

def main(broker: str, topic: str):
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": "group1",
        "auto.offset.reset": "earliest",   
        "enable.auto.commit": False,     
    })
    consumer.subscribe([topic])

    #tp = TopicPartition(topic=topic, partition=1, offset=0)
    #consumer.assign([tp])

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Ошибка: {msg.error()}")
                continue

            data = json.loads(msg.value()) # type: ignore
            print(f"[p{msg.partition()}@{msg.offset()}] {data['device_id']}: "
                  f"{data['temperature']}°C, {data['humidity']}%, {data['voltage']} В")

            consumer.commit(message=msg, asynchronous=False) 
    except KeyboardInterrupt:
        print("Остановка")
    finally:
        consumer.close()   


if __name__ == "__main__":
    main(KAFKA_BROKER, TOPIC)