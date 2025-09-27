from kafka import KafkaConsumer
import json
import time

def safe_json_loads(m):
    try:
        return json.loads(m.decode("utf-8"))
    except Exception:
        return m.decode("utf-8") 


consumer = KafkaConsumer(
    "demo-topic",
    bootstrap_servers="localhost:9093",
    value_deserializer=safe_json_loads,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="test-group"
)

window = []
window_size_seconds = 5
start_time = time.time()

try:
    for message in consumer:
        window.append(message.value)
        current_time = time.time()
        
        if current_time - start_time >= window_size_seconds:
            print(f"Procesando ventana ({len(window)} mensajes):")

            enriched_window = []
            for msg in window:
                if isinstance(msg, dict):
                    if msg.get("value", 0) > 50:
                        msg["category"] = "alto"
                    else:
                        msg["category"] = "bajo"
                    enriched_window.append(msg)
                 
            print(enriched_window)
            window.clear()
            start_time = current_time

        consumer.commit()

except KeyboardInterrupt:
    print("Deteniendo consumer...")
finally:
    consumer.close()
