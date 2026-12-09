# Práctica Kafka: pipeline IoT con Python, MongoDB y Spark Structured Streaming

Alumno: Ariel López Miranda · Manejo Masivo de Datos · IDIA · UPQ

Todos los scripts se conectan al broker en `localhost:9092` y a MongoDB en `localhost:27017`, que se levantan con el `docker-compose.yml` de este repositorio.

## Scripts

| Script | Actividad | Qué hace |
| --- | --- | --- |
| `productor_iot.py` | 1 | Cada 2 segundos publica en `telemetria-iot` un JSON con `sensor_id` (S-01 a S-04) y `temperatura` (15 a 38 °C). |
| `consumidor_iot.py` | 1 | Lee `telemetria-iot`, agrega `ubicacion`, `responsable` y `timestamp` y guarda el documento en la colección `telemetria_enriquecida`. |
| `productor_sensor.py` | 2 | Cada segundo publica en `telemetria-bruta` un JSON con `sensor_id`, `temperatura` y `timestamp`. |
| `filtro_alertas.py` | 2 | Consume `telemetria-bruta` y republica en `alertas-criticas` solo las lecturas con temperatura mayor a 30 °C. |
| `consumidor_mongodb.py` | 2 | Lee `alertas-criticas` e inserta cada mensaje en la colección `alertas_temperatura`. |
| `spark_conteo.py` | 3 | Structured Streaming: cuenta las alertas por sensor y muestra la tabla en consola cada 5 segundos (`complete`). |
| `spark_ventana.py` | 3 | Structured Streaming: temperatura media por sensor en ventana de 30 s con desplazamiento de 10 s, watermark de 30 s (`update`). |

## Ejecución

```bash
docker compose up -d
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

Actividad 1: `python consumidor_iot.py` y, en otra terminal, `python productor_iot.py`.

Actividad 2: una terminal por script: `consumidor_mongodb.py`, `filtro_alertas.py` y `productor_sensor.py`.

Actividad 3 (con la Actividad 2 corriendo), dentro de un contenedor de Spark con `--network host`:

```bash
python spark_conteo.py
python spark_ventana.py
```

Los scripts de Spark detectan la versión de PySpark y descargan el conector de Kafka que le corresponde.
