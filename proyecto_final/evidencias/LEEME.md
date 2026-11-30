# Evidencias de ejecución (30-11-2026, instancia AWS EC2)

- Archivos `.png`: capturas de pantalla.
- Archivos `registro_*.txt`: texto copiado directamente de la terminal durante la misma ejecución.

| Archivo | Qué muestra |
|---|---|
| 01_creacion_fork.png, 02_fork_publico_github.png | Fork público del repositorio del curso |
| 03_contenedores_levantados.png | `docker compose up` de zookeeper, kafka y spark-master en la EC2 |
| registro_01_topico_y_hosts.txt | Volumen montado en spark-master, resolución del broker y tópico con 3 particiones |
| registro_02_productor_modo_historico.txt | Productor: 608 lecturas publicadas con partición y offset |
| registro_03_spark_streaming_microlotes.txt | Micro-lotes de Spark Structured Streaming leyendo de Kafka |
| registro_04_productor_modo_actual_y_error_unicode.txt | Modo actual (32 lecturas), JSON persistidos y el error de codificación de Python 2 antes de corregirlo |
| registro_05_indicadores_spark.txt | Tablas de los dos indicadores, calidad de datos y escritura de los JSON |
| 04_carga_automatica_google_sheets.png | `subir_sheets.py` cargando los 4 resultados a Google Sheets |
| 05_dashboard_looker_studio.png | Dashboard publicado en Looker Studio |
