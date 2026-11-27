import json
from kafka import KafkaConsumer
from configs import kafka_config, MY_NAME

alert_topic = f"alerts_{MY_NAME}"

consumer = KafkaConsumer(
    alert_topic,
    bootstrap_servers=kafka_config["bootstrap_servers"],
    security_protocol=kafka_config["security_protocol"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=f"alerts_viewer_{MY_NAME}",
)

print(f"Зчитування алертів із топіка '{alert_topic}'...\n")

try:
    for message in consumer:
        print(json.dumps(message.value, ensure_ascii=False))
except KeyboardInterrupt:
    print("\nЗчитування зупинено.")
finally:
    consumer.close()
