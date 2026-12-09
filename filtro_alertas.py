import json

from kafka import KafkaConsumer, KafkaProducer

TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Filtro iniciado. Se republican las lecturas con temperatura > {UMBRAL}.")

try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, value=dato)
            print(f"ALERTA republicada: {dato}")
        else:
            print(f"Descartada: {dato}")
except KeyboardInterrupt:
    print("Filtro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
