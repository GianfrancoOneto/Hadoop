"""
Agrega al servicio spark-master del docker-compose.yml el volumen
./proyecto_final:/proyecto (código y datos del proyecto). Ejecutar una sola vez
desde la raíz del fork:  python3 proyecto_final/scripts/agregar_volumen_spark.py
"""
import sys

RUTA = "docker-compose.yml"
MARCA = "      - ./proyecto_final:/proyecto"

with open(RUTA, encoding="utf-8") as f:
    lineas = f.read().split("\n")

if MARCA in lineas:
    print("El volumen ya estaba configurado.")
    sys.exit(0)

for i, linea in enumerate(lineas):
    if linea.strip() == "container_name: spark-master":
        lineas[i + 1:i + 1] = ["    volumes:", MARCA]
        break
else:
    print("No se encontró el servicio spark-master.")
    sys.exit(1)

with open(RUTA, "w", encoding="utf-8") as f:
    f.write("\n".join(lineas))
print("Volumen agregado a spark-master: ./proyecto_final -> /proyecto")
