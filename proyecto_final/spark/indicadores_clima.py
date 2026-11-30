# -*- coding: utf-8 -*-
"""
Spark (batch): lee las lecturas JSON guardadas por streaming_clima.py, elimina
duplicados y calcula los indicadores del proyecto. Los resultados se escriben
como JSON en /proyecto/data/resultados/<indicador>/.

Indicador 1 - Perfil térmico por ciudad:
    temperatura media, mínima, máxima, amplitud térmica (máx - mín),
    sensación térmica media y humedad media.
Indicador 2 - Índice de condiciones adversas por ciudad:
    porcentaje de lecturas con precipitación >= 0.5 mm, ráfagas >= 40 km/h
    o código de clima >= 61 (lluvia, nieve, chubascos o tormenta), y su nivel.
Además: serie temporal de temperatura (para el gráfico de líneas) y un resumen
de calidad de datos (lecturas leídas, duplicadas y únicas).
"""
from __future__ import print_function

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE = os.getenv("BASE_DIR", "/proyecto/data")
RUTA_RAW = BASE + "/raw/clima"
RUTA_RES = BASE + "/resultados"

UMBRAL_PRECIPITACION = 0.5   # mm en la hora / intervalo
UMBRAL_RAFAGAS = 40.0        # km/h
CODIGO_ADVERSO = 61          # códigos WMO >= 61: lluvia, nieve, chubascos, tormenta

spark = (SparkSession.builder
         .master("local[2]")
         .appName("Clima_Indicadores")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def guardar(df, nombre):
    ruta = RUTA_RES + "/" + nombre
    df.coalesce(1).write.mode("overwrite").json(ruta)
    print("  -> {} ({} filas) en {}".format(nombre, df.count(), ruta))


# 1. Lectura de los JSON generados por el streaming
crudo = spark.read.json(RUTA_RAW)
total_leidas = crudo.count()
print("Lecturas leídas desde {}: {}".format(RUTA_RAW, total_leidas))

# 2. Limpieza y deduplicación.
#    Una misma observación (ciudad + hora) puede llegar varias veces si el productor
#    se ejecuta de nuevo. Se conserva la captura más reciente.
ventana = Window.partitionBy("ciudad", "hora_observacion").orderBy(F.col("hora_captura").desc())
lecturas = (crudo
            .withColumn("rn", F.row_number().over(ventana))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .withColumn("ts_observacion",
                        F.to_timestamp("hora_observacion", "yyyy-MM-dd'T'HH:mm"))
            .withColumn("adversa",
                        ((F.coalesce(F.col("precipitacion"), F.lit(0.0)) >= UMBRAL_PRECIPITACION) |
                         (F.coalesce(F.col("rafagas"), F.lit(0.0)) >= UMBRAL_RAFAGAS) |
                         (F.coalesce(F.col("codigo_clima"), F.lit(0)) >= CODIGO_ADVERSO))
                        .cast("int"))
            .cache())
total_unicas = lecturas.count()
print("Lecturas únicas tras eliminar duplicados: {}".format(total_unicas))

# 3. Indicador 1: perfil térmico por ciudad
indicador1 = (lecturas.groupBy("ciudad", "region", "zona", "latitud", "longitud")
              .agg(F.count("*").alias("n_lecturas"),
                   F.round(F.avg("temperatura"), 2).alias("temp_media"),
                   F.round(F.min("temperatura"), 2).alias("temp_min"),
                   F.round(F.max("temperatura"), 2).alias("temp_max"),
                   F.round(F.max("temperatura") - F.min("temperatura"), 2).alias("amplitud_termica"),
                   F.round(F.avg("sensacion_termica"), 2).alias("sensacion_media"),
                   F.round(F.avg("humedad"), 1).alias("humedad_media"),
                   F.min("hora_observacion").alias("desde"),
                   F.max("hora_observacion").alias("hasta"))
              .orderBy(F.col("latitud").desc()))

# 4. Indicador 2: índice de condiciones adversas por ciudad
indicador2 = (lecturas.groupBy("ciudad", "region", "zona", "latitud", "longitud")
              .agg(F.count("*").alias("n_lecturas"),
                   F.sum("adversa").alias("lecturas_adversas"),
                   F.round(F.sum(F.coalesce(F.col("precipitacion"), F.lit(0.0))), 2)
                    .alias("precipitacion_total_mm"),
                   F.round(F.max("rafagas"), 1).alias("rafaga_max_kmh"))
              .withColumn("pct_adverso",
                          F.round(F.col("lecturas_adversas") * 100.0 / F.col("n_lecturas"), 1))
              .withColumn("nivel_riesgo",
                          F.when(F.col("pct_adverso") >= 50, "Alto")
                           .when(F.col("pct_adverso") >= 20, "Medio")
                           .otherwise("Bajo"))
              .orderBy(F.col("pct_adverso").desc(), F.col("rafaga_max_kmh").desc()))

# 5. Serie temporal (temperatura por ciudad y hora) para el gráfico de líneas
serie = (lecturas
         .withColumn("hora", F.date_format(F.col("ts_observacion"), "yyyy-MM-dd HH:00"))
         .groupBy("hora", "ciudad", "zona")
         .agg(F.round(F.avg("temperatura"), 2).alias("temperatura"),
              F.round(F.sum(F.coalesce(F.col("precipitacion"), F.lit(0.0))), 2).alias("precipitacion"),
              F.round(F.max("rafagas"), 1).alias("rafagas"))
         .orderBy("hora", "ciudad"))

# 6. Calidad de datos y trazabilidad del cálculo
calidad = spark.createDataFrame(
    [(total_leidas, total_unicas, total_leidas - total_unicas)],
    ["lecturas_leidas", "lecturas_unicas", "duplicados_eliminados"]) \
    .crossJoin(lecturas.agg(F.countDistinct("ciudad").alias("ciudades"),
                            F.min("hora_observacion").alias("desde"),
                            F.max("hora_observacion").alias("hasta"))) \
    .withColumn("fecha_calculo", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))

print("\nIndicador 1 - Perfil térmico por ciudad")
indicador1.show(20, False)
print("Indicador 2 - Índice de condiciones adversas")
indicador2.show(20, False)
print("Calidad de datos")
calidad.show(1, False)

print("Guardando resultados JSON:")
guardar(indicador1, "indicador1_perfil_termico")
guardar(indicador2, "indicador2_condiciones_adversas")
guardar(serie, "serie_temporal_temperatura")
guardar(calidad, "calidad_datos")

spark.stop()
