# -*- coding: utf-8 -*-
"""
Spark Structured Streaming: consume el tópico Kafka de clima, valida los mensajes
y guarda las lecturas válidas como archivos JSON en una carpeta persistente.

Se ejecuta dentro del contenedor spark-master. La carpeta /proyecto está montada
desde el anfitrión (~/Hadoop/proyecto_final), por lo que los JSON sobreviven a la
detención del proceso e incluso a la recreación del contenedor.

Variables de entorno:
  KAFKA_TOPIC      tópico a leer (por defecto clima_chile)
  KAFKA_BOOTSTRAP  broker (por defecto kafka:9092)
  BASE_DIR         carpeta base de datos (por defecto /proyecto/data)
  DURACION_SEG     segundos que queda activa la consulta (0 = hasta Ctrl+C)
"""
from __future__ import print_function

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType)

TOPICO = os.getenv("KAFKA_TOPIC", "clima_chile")
BROKER = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
BASE = os.getenv("BASE_DIR", "/proyecto/data")
DURACION = int(os.getenv("DURACION_SEG", "0"))

RUTA_RAW = BASE + "/raw/clima"
CKPT_RAW = BASE + "/checkpoints/raw_clima"
CKPT_CONSOLA = BASE + "/checkpoints/consola_clima"

ESQUEMA = StructType([
    StructField("id_lectura", StringType()),
    StructField("ciudad", StringType()),
    StructField("region", StringType()),
    StructField("zona", StringType()),
    StructField("latitud", DoubleType()),
    StructField("longitud", DoubleType()),
    StructField("hora_observacion", StringType()),
    StructField("hora_captura", StringType()),
    StructField("tipo", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("humedad", DoubleType()),
    StructField("sensacion_termica", DoubleType()),
    StructField("precipitacion", DoubleType()),
    StructField("viento", DoubleType()),
    StructField("rafagas", DoubleType()),
    StructField("codigo_clima", IntegerType()),
])

spark = (SparkSession.builder
         .master("local[2]")
         .appName("Clima_Streaming_Kafka")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

entrada = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .load())

# Se conservan los metadatos de Kafka para poder rastrear cada lectura
lecturas = (entrada
            .select(F.col("partition").alias("kafka_particion"),
                    F.col("offset").alias("kafka_offset"),
                    F.col("timestamp").alias("kafka_timestamp"),
                    F.from_json(F.col("value").cast("string"), ESQUEMA).alias("d"))
            .select("kafka_particion", "kafka_offset", "kafka_timestamp", "d.*"))

# Validación: se descartan mensajes mal formados o con valores fuera de rango físico
validas = (lecturas
           .filter(F.col("ciudad").isNotNull() & F.col("hora_observacion").isNotNull())
           .filter(F.col("temperatura").between(-40.0, 55.0))
           .filter(F.col("humedad").isNull() | F.col("humedad").between(0.0, 100.0))
           .filter(F.col("precipitacion").isNull() | (F.col("precipitacion") >= 0.0))
           .withColumn("fecha_proceso", F.current_timestamp()))

# Sink 1: archivos JSON persistentes (una línea JSON por lectura)
guardado = (validas.writeStream
            .format("json")
            .option("path", RUTA_RAW)
            .option("checkpointLocation", CKPT_RAW)
            .outputMode("append")
            .trigger(processingTime="20 seconds")
            .start())

# Sink 2: consola, para observar los micro-lotes durante la demostración
consola = (validas.select("kafka_particion", "kafka_offset", "ciudad", "tipo",
                          "hora_observacion", "temperatura", "precipitacion", "rafagas")
           .writeStream
           .format("console")
           .option("truncate", "false")
           .option("numRows", 20)
           .option("checkpointLocation", CKPT_CONSOLA)
           .outputMode("append")
           .trigger(processingTime="20 seconds")
           .start())

print("Leyendo tópico {} desde {}. JSON en {}".format(TOPICO, BROKER, RUTA_RAW))
try:
    if DURACION > 0:
        guardado.awaitTermination(DURACION)
    else:
        guardado.awaitTermination()
except KeyboardInterrupt:
    pass
finally:
    for q in (guardado, consola):
        try:
            if q.isActive:
                q.stop()
        except Exception:
            pass
    spark.stop()
    print("Consulta detenida. Los JSON quedan en {}".format(RUTA_RAW))
