import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "citybikes_stations"
BOOTSTRAP = "172.27.1.16:9092"
INTERVALO_SEG = 30  # cada cuántos segundos consulta la API

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
)

ciclo = 0
while True:
    ciclo += 1
    resp = requests.get(URL, timeout=30)
    resp.raise_for_status()
    estaciones = resp.json()["data"]["stations"]
    capturado = datetime.now(timezone.utc).isoformat()

    envios = []
    for e in estaciones:
        mensaje = {
            "station_id": e["station_id"],
            "num_bikes_available": e.get("num_bikes_available"),
            "num_docks_available": e.get("num_docks_available"),
            "last_reported": e.get("last_reported"),
            "capturado_en": capturado,
        }
        # la clave del mensaje es station_id
        envios.append(producer.send(TOPICO, key=e["station_id"], value=mensaje))

    producer.flush()

    print(f"--- Ciclo {ciclo}: {len(envios)} estaciones publicadas ({capturado}) ---")
    for f in envios[:5]:  # muestra las confirmaciones de las primeras 5
        meta = f.get(timeout=10)
        print(f"  topic={meta.topic} particion={meta.partition} offset={meta.offset}")

    time.sleep(INTERVALO_SEG)
