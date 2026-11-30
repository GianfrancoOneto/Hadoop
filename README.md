# Clima Chile NRT: prototipo Big Data con Kafka, Spark y Looker Studio
 
Examen final de Big Data (UDLA). Fork del repositorio del curso [juliopez/Hadoop](https://github.com/juliopez/Hadoop).
 
**Integrante:** Gianfranco Oneto (trabajo individual, modalidad presencial)
 
| Entregable | Enlace |
|---|---|
| Dashboard Looker Studio | [Clima Chile NRT - Indicadores Spark](https://datastudio.google.com/reporting/c6e3613c-cf7e-4912-aa0c-6a15968ce4dc) |
| Informe técnico (PDF) | [proyecto_final/docs/informe_tecnico.pdf](proyecto_final/docs/informe_tecnico.pdf) |
| Código del proyecto | [proyecto_final/](proyecto_final/) |
| JSON de ejemplo producidos por Spark | [proyecto_final/resultados_ejemplo/](proyecto_final/resultados_ejemplo/) |
 
## Problema y API
 
El prototipo monitorea las condiciones del clima en 16 ciudades de Chile, de Arica a Punta Arenas, para comparar su perfil térmico y detectar dónde se concentran las condiciones adversas (lluvia, nieve o ráfagas fuertes). Los datos vienen de la API [Open-Meteo](https://open-meteo.com/), que es gratuita, no exige registro ni API key (uso no comercial, hasta 10.000 consultas diarias) y entrega mediciones actuales y horarias en JSON. Una sola consulta trae todas las ciudades.
 
## Arquitectura
 
```mermaid
flowchart LR
    A[API Open-Meteo] -->|requests, cada N min| B[Productor Python<br>EC2 anfitrión]
    B -->|clave = ciudad| C[(Kafka<br>tópico clima_ID<br>3 particiones)]
    C --> D[Spark Structured Streaming<br>spark-master]
    D -->|JSON por lectura| E[(proyecto_final/data/raw<br>volumen persistente)]
    E --> F[Spark batch<br>indicadores_clima.py]
    F -->|JSON| G[(data/resultados)]
    G --> H[exportar_resultados.py<br>JSON y CSV]
    H -->|subir_sheets.py<br>Google Sheets API| I[Google Sheets]
    I --> J[Looker Studio]
```
 
Todo corre en una instancia AWS EC2 (Ubuntu) con la infraestructura Docker del curso. Se usan los contenedores `zookeeper`, `kafka` (landoop/fast-data-dev, Kafka 3.9) y `spark-master` (Spark 2.4.0). HDFS y Hive no se usan en el flujo.
 
## Indicadores calculados en Spark
 
1. **Perfil térmico por ciudad** (`indicador1_perfil_termico`): temperatura media, mínima, máxima, amplitud térmica (máx − mín), sensación térmica media y humedad media.
2. **Índice de condiciones adversas** (`indicador2_condiciones_adversas`): porcentaje de lecturas con precipitación ≥ 0,5 mm, ráfagas ≥ 40 km/h o código de clima WMO ≥ 61. Se clasifica en Bajo (< 20 %), Medio (20 % a 49 %) y Alto (≥ 50 %).
Spark también genera `serie_temporal_temperatura` (para el gráfico de líneas) y `calidad_datos` (lecturas leídas, duplicadas y únicas). Antes de calcular, elimina duplicados por ciudad y hora de observación, porque volver a ejecutar el productor publica de nuevo las mismas horas.
 
## Estructura
 
```
docker-compose.yml               # se agregó el volumen ./proyecto_final:/proyecto en spark-master
proyecto_final/
├── config.env                   # ID, tópico e id de la planilla
├── requirements.txt             # requests, kafka-python, gspread
├── productor/productor_openmeteo.py
├── spark/streaming_clima.py     # Kafka -> validación -> JSON persistente
├── spark/indicadores_clima.py   # JSON -> deduplicación -> indicadores -> JSON
├── scripts/                     # arranque, ejecución, exportación y carga a Sheets
├── data/                        # datos generados (no se suben, ver .gitignore)
├── resultados_ejemplo/          # copia de los JSON reales producidos por Spark
├── evidencias/                  # capturas de la ejecución
└── docs/informe_tecnico.pdf
```
 
## Cómo reproducirlo
 
Requisitos: instancia EC2 Ubuntu con Docker y Docker Compose, y este fork clonado en `~/Hadoop`.
 
```bash
# 1. Infraestructura (una vez)
cd ~/Hadoop
python3 proyecto_final/scripts/agregar_volumen_spark.py      # ya aplicado en este fork
sudo docker compose up -d zookeeper kafka spark-master
sudo docker ps
 
# 2. Entorno Python del productor
python3 -m venv ~/kafka-lab-venv && source ~/kafka-lab-venv/bin/activate
pip install -r ~/Hadoop/proyecto_final/requirements.txt
 
# 3. Resolución del nombre del broker y creación del tópico
cd ~/Hadoop/proyecto_final
nano config.env                       # definir ID
./scripts/configurar_hosts.sh
./scripts/crear_topico.sh
 
# 4. Consumo con Spark (terminal 2, queda activo)
./scripts/ejecutar_streaming.sh
 
# 5. Productor (terminal 1)
source config.env
KAFKA_TOPIC=$TOPIC python productor/productor_openmeteo.py --modo historico
KAFKA_TOPIC=$TOPIC python productor/productor_openmeteo.py --modo actual --iteraciones 6 --intervalo 120
 
# 6. Indicadores con Spark y exportación
./scripts/ejecutar_indicadores.sh
python scripts/exportar_resultados.py
 
# 7. Carga a Google Sheets (manual: importar los CSV de data/exportados; automática:)
./scripts/pipeline_automatico.sh 15 4
```
 
**Por qué `configurar_hosts.sh`:** el broker se anuncia con el hostname de su contenedor (por ejemplo `8ab693071d7d:9092`), que el anfitrión y spark-master no resuelven. La variable `KAFKA_ADVERTISED_HOST_NAME` del compose no tiene efecto en Kafka 3.x. El script asocia ese nombre a la IP fija del contenedor (172.27.1.16) sin modificar Kafka.
 
## Persistencia de los JSON
 
| Contenido | En el contenedor spark-master | En el anfitrión EC2 |
|---|---|---|
| Lecturas válidas (streaming) | `/proyecto/data/raw/clima/part-*.json` | `~/Hadoop/proyecto_final/data/raw/clima/` |
| Indicadores | `/proyecto/data/resultados/<indicador>/part-*.json` | `~/Hadoop/proyecto_final/data/resultados/` |
| Checkpoints | `/proyecto/data/checkpoints/` | `~/Hadoop/proyecto_final/data/checkpoints/` |
 
`/proyecto` es un volumen montado desde el anfitrión, así que los archivos siguen disponibles al detener Spark e incluso si el contenedor se recrea. Se comprueba con `sudo docker exec spark-master ls /proyecto/data/resultados` después de detener el proceso.
 
## Google Sheets y Looker Studio
 
- **Automático:** `subir_sheets.py` usa una cuenta de servicio de Google Cloud con la API de Google Sheets habilitada. El archivo `credenciales.json` queda solo en la instancia (está en `.gitignore`) y la planilla se comparte como Editor con el correo de la cuenta de servicio.
- **Manual (respaldo):** importar cada CSV de `data/exportados/` en una hoja con el mismo nombre. La configuración regional de la planilla debe ser Estados Unidos para que los decimales con punto se lean como números.
- **Looker Studio:** fuente de datos Google Sheets, una por hoja. Gráficos: columnas de temperatura mínima, media y máxima por ciudad de norte a sur (indicador 1), columnas del porcentaje de horas adversas y la ráfaga máxima por ciudad (indicador 2) y líneas de temperatura media por hora y zona (serie temporal).
No se publican contraseñas, tokens, claves privadas ni credenciales AWS en este repositorio.
 
