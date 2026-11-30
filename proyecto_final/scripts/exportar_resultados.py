"""
Extrae los resultados JSON generados por Spark (un archivo part-*.json por indicador,
con una línea JSON por registro) y los deja listos para Google Sheets:

  data/exportados/<indicador>.json   arreglo JSON legible
  data/exportados/<indicador>.csv    CSV con encabezado (para importación manual)

Uso (en el anfitrión, desde la carpeta proyecto_final):
  python scripts/exportar_resultados.py
"""
import csv
import glob
import json
import os
import sys

BASE = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data"))
RESULTADOS = os.path.join(BASE, "resultados")
SALIDA = os.path.join(BASE, "exportados")

INDICADORES = [
    "indicador1_perfil_termico",
    "indicador2_condiciones_adversas",
    "serie_temporal_temperatura",
    "calidad_datos",
]


def leer_indicador(nombre):
    filas = []
    for archivo in sorted(glob.glob(os.path.join(RESULTADOS, nombre, "part-*.json"))):
        with open(archivo, encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if linea:
                    filas.append(json.loads(linea))
    return filas


def columnas(filas):
    orden = []
    for fila in filas:
        for clave in fila:
            if clave not in orden:
                orden.append(clave)
    return orden


def main():
    os.makedirs(SALIDA, exist_ok=True)
    resumen = {}
    for nombre in INDICADORES:
        filas = leer_indicador(nombre)
        if not filas:
            print(f"AVISO: no hay resultados para {nombre}. ¿Se ejecutó indicadores_clima.py?")
            continue
        cols = columnas(filas)
        with open(os.path.join(SALIDA, nombre + ".json"), "w", encoding="utf-8") as f:
            json.dump(filas, f, ensure_ascii=False, indent=2)
        with open(os.path.join(SALIDA, nombre + ".csv"), "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(filas)
        resumen[nombre] = len(filas)
        print(f"{nombre}: {len(filas)} filas -> {SALIDA}/{nombre}.json y .csv")
    return 0 if resumen else 1


if __name__ == "__main__":
    sys.exit(main())
