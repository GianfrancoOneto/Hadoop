#!/usr/bin/env bash
# Calcula los indicadores con Spark a partir de los JSON guardados por el streaming.
set -euo pipefail
cd "$(dirname "$0")/.." && source config.env
sudo docker exec -e PYTHONIOENCODING=utf-8 -e BASE_DIR="$DIR_CONTENEDOR/data" spark-master \
  /spark/bin/spark-submit --master "local[2]" "$DIR_CONTENEDOR/spark/indicadores_clima.py"
