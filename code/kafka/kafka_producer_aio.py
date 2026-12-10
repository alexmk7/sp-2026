import asyncio
import random

from confluent_kafka.experimental.aio import (
    AIOProducer,
)

KAFKA_BROKER = "localhost:9092"
TOPICS = ["words", "words_new"]
WORDS = ["hello", "world", "hey", "no", "yes"]


def gen_text() -> str:
    return " ".join(random.choices(WORDS, k=random.randint(2, 10)))


async def send_loop(producer: AIOProducer, topic: str):
    while True:
        text = gen_text()
        delivery = await producer.produce(topic, key="", value=text)  
        await producer.flush()
        try:
            msg = await delivery                            
            print(f"{topic}: партиция {msg.partition()}, offset {msg.offset()}: {text}")
        except Exception as e:  # noqa: BLE001
            print(f"{topic}: ошибка доставки: {e}")
        await asyncio.sleep(random.uniform(0.5, 2.0))


async def main(broker: str):
    producer = AIOProducer({"bootstrap.servers": broker},  buffer_timeout=0.1)
    try:
        #await asyncio.gather(*(send_loop(producer, t) for t in TOPICS))
        await send_loop(producer, "words")
    finally:
        await producer.close()


if __name__ == "__main__":
    try:
        asyncio.run(main(KAFKA_BROKER))
    except KeyboardInterrupt:
        print("Остановка")