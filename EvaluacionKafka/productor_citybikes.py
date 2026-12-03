import json
import os
import time
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "172.27.1.16:9092")
TOPICO = "bicing_abastecimiento_LucianoBenjamin"
INTERVALO = 30

def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        acks="all"
    )

    consulta = 0

    try:
        while True:
            consulta += 1
            respuesta = requests.get(URL, timeout=20)
            respuesta.raise_for_status()
            estaciones = respuesta.json()["data"]["stations"]

            print("\nFecha:", datetime.now(timezone.utc).isoformat())
            print("Consulta:", consulta)
            print("Topico:", TOPICO)
            print("Estaciones obtenidas:", len(estaciones))

            publicados = 0

            for estacion in estaciones:
                registro = {
                    "station_id": str(estacion["station_id"]),
                    "num_bikes_available": int(estacion["num_bikes_available"]),
                    "num_docks_available": int(estacion["num_docks_available"]),
                    "last_reported": int(estacion["last_reported"])
                }

                confirmacion = productor.send(
                    TOPICO,
                    key=registro["station_id"].encode("utf-8"),
                    value=json.dumps(registro).encode("utf-8")
                ).get(timeout=20)

                publicados += 1

                if publicados <= 5:
                    print(
                        "Estacion:", registro["station_id"],
                        "| Bicicletas:", registro["num_bikes_available"],
                        "| Particion:", confirmacion.partition,
                        "| Offset:", confirmacion.offset
                    )

            productor.flush()
            print("Total publicado:", publicados)
            print("Siguiente consulta en", INTERVALO, "segundos")
            time.sleep(INTERVALO)

    except KeyboardInterrupt:
        print("\nProductor detenido correctamente")

    finally:
        productor.flush()
        productor.close()

main()
