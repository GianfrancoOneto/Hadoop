"""
Transferencia automática de los resultados de Spark a Google Sheets (Google Sheets API).

Lee data/exportados/<indicador>.json (generados por exportar_resultados.py) y reemplaza
el contenido de una hoja con el mismo nombre dentro de la planilla indicada. También
registra la hora de la última carga en la hoja "actualizacion".

Requisitos (una sola vez, ver README):
  - Una cuenta de servicio de Google Cloud con la API de Google Sheets habilitada.
  - Su archivo de credenciales en proyecto_final/credenciales.json (NO se sube a GitHub).
  - La planilla compartida con el correo de la cuenta de servicio como Editor.

Uso:
  SHEET_ID=<id de la planilla> python scripts/subir_sheets.py
"""
import json
import os
import sys
from datetime import datetime

import gspread

RAIZ = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
EXPORTADOS = os.path.join(RAIZ, "data", "exportados")
CREDENCIALES = os.getenv("GOOGLE_CREDENCIALES", os.path.join(RAIZ, "credenciales.json"))
SHEET_ID = os.getenv("SHEET_ID")

INDICADORES = [
    "indicador1_perfil_termico",
    "indicador2_condiciones_adversas",
    "serie_temporal_temperatura",
    "calidad_datos",
]


def a_filas(registros):
    cols = []
    for r in registros:
        for c in r:
            if c not in cols:
                cols.append(c)
    filas = [cols]
    for r in registros:
        filas.append(["" if r.get(c) is None else r.get(c) for c in cols])
    return filas


def hoja(planilla, nombre, filas, columnas):
    try:
        ws = planilla.worksheet(nombre)
    except gspread.WorksheetNotFound:
        ws = planilla.add_worksheet(title=nombre, rows=max(filas, 100), cols=max(columnas, 10))
    return ws


def main():
    if not SHEET_ID:
        print("Falta la variable SHEET_ID (id de la planilla de Google Sheets).")
        return 1
    cliente = gspread.service_account(filename=CREDENCIALES)
    planilla = cliente.open_by_key(SHEET_ID)

    cargados = []
    for nombre in INDICADORES:
        ruta = os.path.join(EXPORTADOS, nombre + ".json")
        if not os.path.exists(ruta):
            print(f"AVISO: no existe {ruta}, se omite.")
            continue
        with open(ruta, encoding="utf-8") as f:
            registros = json.load(f)
        filas = a_filas(registros)
        ws = hoja(planilla, nombre, len(filas) + 10, len(filas[0]) + 2)
        ws.clear()
        ws.update(range_name="A1", values=filas, value_input_option="USER_ENTERED")
        cargados.append((nombre, len(registros)))
        print(f"{nombre}: {len(registros)} filas cargadas en la hoja '{nombre}'")

    ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ws = hoja(planilla, "actualizacion", 20, 3)
    ws.clear()
    ws.update(range_name="A1",
              values=[["hoja", "filas", "ultima_carga"]] + [[n, c, ahora] for n, c in cargados],
              value_input_option="USER_ENTERED")
    print(f"Carga terminada a las {ahora}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
