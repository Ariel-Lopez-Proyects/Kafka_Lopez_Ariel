import json
import random
import time

from kafka import KafkaProducer

TOPIC = "telemetria-iot"

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print("Productor IoT iniciado. Ctrl+C para detenerlo.")

try:
    while True:
        mensaje = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1),
        }
        producer.send(TOPIC, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Productor detenido.")
finally:
    producer.flush()
    producer.close()
