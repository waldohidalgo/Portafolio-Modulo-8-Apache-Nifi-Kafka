from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9093",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
)

for i in range(5):
    msg = {"event": f"mensaje {i}","value": i}
    producer.send("demo-topic", msg)
    print("Enviado:", msg)

producer.flush(timeout=10)
