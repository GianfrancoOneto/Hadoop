#!/usr/bin/env bash
# Automatización (nivel avanzado): cada INTERVALO minutos recalcula los indicadores con
# Spark, exporta los JSON y los sube a Google Sheets. Looker Studio toma los cambios
# según la frescura de datos configurada en la fuente (mínimo 15 minutos).
# Uso: ./scripts/pipeline_automatico.sh [minutos] [repeticiones]
set -euo pipefail
cd "$(dirname "$0")/.." && source config.env
INTERVALO=${1:-15}
VECES=${2:-4}
for i in $(seq 1 "$VECES"); do
  echo "=== Ciclo $i/$VECES - $(date '+%Y-%m-%d %H:%M:%S') ==="
  ./scripts/ejecutar_indicadores.sh
  python scripts/exportar_resultados.py
  SHEET_ID="$SHEET_ID" python scripts/subir_sheets.py
  if [ "$i" -lt "$VECES" ]; then sleep $((INTERVALO * 60)); fi
done
