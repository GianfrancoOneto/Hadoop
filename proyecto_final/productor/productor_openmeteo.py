"""
Productor Kafka: consulta Open-Meteo y publica lecturas de clima de ciudades chilenas.

Modos:
  historico -> publica una vez las lecturas horarias de las últimas N horas (past_days=1).
  actual    -> consulta el clima actual cada INTERVALO segundos, ITERACIONES veces.

Cada mensaje es un JSON con una lectura de una ciudad. La clave Kafka es el nombre
de la ciudad, así todas las lecturas de una ciudad quedan en la misma partición.

Uso:
  KAFKA_TOPIC=clima_ID python productor_openmeteo.py --modo historico
  KAFKA_TOPIC=clima_ID python productor_openmeteo.py --modo actual --iteraciones 12 --intervalo 300
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.open-meteo.com/v1/forecast"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "clima_chile")
ZONA_HORARIA = "America/Santiago"

# Ciudad, región, macrozona, latitud, longitud
CIUDADES = [
    ("Arica", "Arica y Parinacota", "Norte", -18.48, -70.31),
    ("Iquique", "Tarapacá", "Norte", -20.21, -70.15),
    ("Antofagasta", "Antofagasta", "Norte", -23.65, -70.40),
    ("Calama", "Antofagasta", "Norte", -22.46, -68.93),
    ("Copiapó", "Atacama", "Norte", -27.37, -70.33),
    ("La Serena", "Coquimbo", "Centro", -29.90, -71.25),
    ("Valparaíso", "Valparaíso", "Centro", -33.05, -71.62),
    ("Santiago", "Metropolitana", "Centro", -33.45, -70.67),
    ("Rancagua", "O'Higgins", "Centro", -34.17, -70.74),
    ("Talca", "Maule", "Centro", -35.43, -71.66),
    ("Concepción", "Biobío", "Sur", -36.83, -73.05),
    ("Temuco", "La Araucanía", "Sur", -38.74, -72.60),
    ("Valdivia", "Los Ríos", "Sur", -39.81, -73.25),
    ("Puerto Montt", "Los Lagos", "Sur", -41.47, -72.94),
    ("Coyhaique", "Aysén", "Austral", -45.57, -72.07),
    ("Punta Arenas", "Magallanes", "Austral", -53.16, -70.91),
]

VARIABLES = [
    "temperature_2m", "relative_humidity_2m", "apparent_temperature",
    "precipitation", "wind_speed_10m", "wind_gusts_10m", "weather_code",
]

# Nombre de la variable en la API -> nombre del campo en el mensaje
CAMPOS = {
    "temperature_2m": "temperatura",
    "relative_humidity_2m": "humedad",
    "apparent_temperature": "sensacion_termica",
    "precipitation": "precipitacion",
    "wind_speed_10m": "viento",
    "wind_gusts_10m": "rafagas",
    "weather_code": "codigo_clima",
}


def consultar(modo):
    """Una sola petición para todas las ciudades (la API acepta listas de coordenadas)."""
    params = {
        "latitude": ",".join(str(c[3]) for c in CIUDADES),
        "longitude": ",".join(str(c[4]) for c in CIUDADES),
        "timezone": ZONA_HORARIA,
    }
    if modo == "historico":
        params["hourly"] = ",".join(VARIABLES)
        params["past_days"] = 1
        params["forecast_days"] = 1
        # Se pide también "current" solo para conocer la hora local actual y no publicar pronósticos
        params["current"] = "temperature_2m"
    else:
        params["current"] = ",".join(VARIABLES)

    for intento in range(1, 4):
        try:
            r = requests.get(URL, params=params, timeout=30)
            r.raise_for_status()
            datos = r.json()
            # Con varias coordenadas la API devuelve una lista, con una sola un objeto
            return datos if isinstance(datos, list) else [datos]
        except requests.RequestException as e:
            print(f"  Error consultando la API (intento {intento}/3): {e}")
            time.sleep(5 * intento)
    return []


def construir_lectura(ciudad, hora, valores, tipo, captura):
    nombre, region, zona, lat, lon = ciudad
    lectura = {
        "id_lectura": f"{nombre}|{hora}",
        "ciudad": nombre,
        "region": region,
        "zona": zona,
        "latitud": lat,
        "longitud": lon,
        "hora_observacion": hora,
        "hora_captura": captura,
        "tipo": tipo,
    }
    for var, campo in CAMPOS.items():
        lectura[campo] = valores.get(var)
    return lectura


def lecturas_desde_respuesta(respuesta, modo):
    captura = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lecturas, descartadas = [], 0
    for ciudad, bloque in zip(CIUDADES, respuesta):
        if modo == "historico":
            horario = bloque.get("hourly", {})
            horas = horario.get("time", [])
            # Hora local actual de la ciudad, en el mismo formato que entrega la API
            ahora_local = (bloque.get("current") or {}).get("time", "9999")
            for i, hora in enumerate(horas):
                if hora > ahora_local:  # se descartan las horas futuras (pronóstico)
                    continue
                valores = {v: horario.get(v, [None] * len(horas))[i] for v in VARIABLES}
                if valores["temperature_2m"] is None:
                    descartadas += 1
                    continue
                lecturas.append(construir_lectura(ciudad, hora, valores, "horario", captura))
        else:
            actual = bloque.get("current", {})
            if actual.get("temperature_2m") is None:
                descartadas += 1
                continue
            lecturas.append(construir_lectura(ciudad, actual.get("time"), actual, "actual", captura))
    return lecturas, descartadas


def publicar(productor, lecturas):
    publicados = 0
    for lectura in lecturas:
        meta = productor.send(TOPICO, key=lectura["ciudad"], value=lectura).get(timeout=30)
        publicados += 1
        print(f"  Publicado: {lectura['id_lectura']:<36} temp={lectura['temperatura']:>5} "
              f"| particion={meta.partition} offset={meta.offset}")
    productor.flush()
    return publicados


def main():
    parser = argparse.ArgumentParser(description="Productor Kafka Open-Meteo")
    parser.add_argument("--modo", choices=["historico", "actual"], default="actual")
    parser.add_argument("--iteraciones", type=int, default=12)
    parser.add_argument("--intervalo", type=int, default=300, help="segundos entre consultas")
    args = parser.parse_args()

    print(f"Broker: {BROKER} | Tópico: {TOPICO} | Modo: {args.modo}")
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )

    total = 0
    vueltas = 1 if args.modo == "historico" else args.iteraciones
    try:
        for n in range(1, vueltas + 1):
            print(f"\nConsulta {n}/{vueltas} - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            respuesta = consultar(args.modo)
            if not respuesta:
                print("  Sin respuesta válida de la API, se omite esta consulta.")
            else:
                lecturas, descartadas = lecturas_desde_respuesta(respuesta, args.modo)
                total += publicar(productor, lecturas)
                print(f"  Lecturas publicadas: {len(lecturas)} | descartadas: {descartadas}")
            if n < vueltas:
                time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    finally:
        productor.flush()
        productor.close()
    print(f"\nTotal publicado en {TOPICO}: {total}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
