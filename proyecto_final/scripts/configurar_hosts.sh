#!/usr/bin/env bash
# El broker Kafka (landoop/fast-data-dev, Kafka 3.x) se anuncia con el hostname de su
# contenedor, que ni el anfitrión ni spark-master pueden resolver. Este script agrega
# ese nombre, con la IP fija del contenedor kafka (172.27.1.16), a /etc/hosts del
# anfitrión y de spark-master. Repetirlo si se recrea alguno de los dos contenedores.
set -euo pipefail
IP_KAFKA=172.27.1.16
NOMBRE=$(sudo docker exec kafka hostname)
echo "Kafka se anuncia como: $(sudo docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 2>/dev/null | head -1 | cut -d' ' -f1)"
grep -q " ${NOMBRE}$" /etc/hosts || echo "${IP_KAFKA} ${NOMBRE}" | sudo tee -a /etc/hosts >/dev/null
sudo docker exec spark-master sh -c "grep -q ' ${NOMBRE}\$' /etc/hosts || echo '${IP_KAFKA} ${NOMBRE}' >> /etc/hosts"
echo "Anfitrión:    $(getent hosts "${NOMBRE}")"
echo "spark-master: $(sudo docker exec spark-master grep " ${NOMBRE}$" /etc/hosts)"
