import json

from kafka import KafkaConsumer
from pymongo import MongoClient

TOPIC = "alertas-criticas"

cliente = MongoClient("mongodb://localhost:27017")
coleccion = cliente["invernadero"]["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor MongoDB iniciado. Esperando alertas...")

try:
    for mensaje in consumer:
        documento = dict(mensaje.value)
        coleccion.insert_one(documento)
        documento.pop("_id", None)
        print(f"Insertada en MongoDB: {documento}")
except KeyboardInterrupt:
    print("Consumidor detenido.")
finally:
    consumer.close()
    cliente.close()
