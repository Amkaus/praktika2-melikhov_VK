import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("IoT Датчик запущен. Отправляем данные в Kafka (топик: raw_events)")
try:
    while True:
        event = {
            "event_id": random.randint(10000, 99999),
            "device_id": random.randint(1, 5),
            "temperature": round(random.uniform(20.0, 35.0), 2),
            "timestamp": datetime.now().isoformat()
        }
        producer.send('raw_events', event)
        print(f"Отправлено: {event}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\nОстановка датчика")
finally:
    producer.close()