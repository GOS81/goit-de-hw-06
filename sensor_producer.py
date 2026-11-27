import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from configs import kafka_config, MY_NAME

producer = KafkaProducer(
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

topic_name = f"building_sensors_{MY_NAME}"
sensor_id = random.randint(1000, 9999)

print(f"Датчик #{sensor_id} запущено. Відправка даних у топік '{topic_name}'...")

try:
    while True:
        data = {
            "id": sensor_id,
            "temperature": round(random.uniform(35, 48), 2),
            "humidity": round(random.uniform(55, 85), 2),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        producer.send(topic_name, value=data)
        producer.flush()
        print(f"Відправлено: {data}")
        time.sleep(2)
except KeyboardInterrupt:
    print(f"\nДатчик #{sensor_id} зупинено.")
finally:
    producer.close()
