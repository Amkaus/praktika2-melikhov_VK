import json
import psycopg
from kafka import KafkaConsumer

conn = psycopg.connect(
    host="localhost",
    port="5433",
    dbname="monitoring",
    user="admin",
    password="admin"
)
cursor = conn.cursor()
cursor.execute("""
    CREATE TABLE IF NOT EXISTS live_aggregates (
        id SERIAL PRIMARY KEY,
        device_id INT,
        temperature FLOAT,
        event_time TIMESTAMP
    )
""")
conn.commit()
print("Подключено к PostgreSQL. Таблица live_aggregates готова.")

consumer = KafkaConsumer(
    'raw_events',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Ожидание событий из Kafka")

try:
    for message in consumer:
        event = message.value
        if event['temperature'] > 25.0:
            cursor.execute(
                "INSERT INTO live_aggregates (device_id, temperature, event_time) VALUES (%s, %s, %s)",
                (event['device_id'], event['temperature'], event['timestamp'])
            )
            conn.commit()
            print(f"Записано в БД: Устройство {event['device_id']}, Температура {event['temperature']}")
        else:
            print(f"Пропущено (низкая темп): {event['temperature']}")

except KeyboardInterrupt:
    print("\nОстановка обработчика")
finally:
    consumer.close()
    cursor.close()
    conn.close()