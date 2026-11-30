#!/usr/bin/env bash
# Lanza el consumo Kafka -> Spark Structured Streaming -> JSON persistente.
# Uso: ./scripts/ejecutar_streaming.sh [segundos]   (sin argumento: hasta Ctrl+C)
set -euo pipefail
cd "$(dirname "$0")/.." && source config.env
sudo docker exec -it -e PYTHONIOENCODING=utf-8 -e KAFKA_TOPIC="$TOPIC" -e BASE_DIR="$DIR_CONTENEDOR/data" -e DURACION_SEG="${1:-0}" \
  spark-master /spark/bin/spark-submit --master "local[2]" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  "$DIR_CONTENEDOR/spark/streaming_clima.py"
