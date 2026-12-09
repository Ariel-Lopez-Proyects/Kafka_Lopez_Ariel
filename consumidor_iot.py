import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

TOPIC = "telemetria-iot"

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

cliente = MongoClient("mongodb://localhost:27017")
coleccion = cliente["invernadero"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-iot",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor IoT iniciado. Esperando mensajes...")

try:
    for mensaje in consumer:
        dato = mensaje.value
        info = sensores_info.get(dato["sensor_id"], {})
        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info.get("ubicacion", "Desconocida"),
            "responsable": info.get("responsable", "Desconocido"),
            "timestamp": datetime.now().isoformat(),
        }
        coleccion.insert_one(documento)
        documento.pop("_id", None)
        print(f"Guardado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("Consumidor detenido.")
finally:
    consumer.close()
    cliente.close()
