#!/usr/bin/env bash
# Crea el tópico del proyecto (3 particiones, factor de replicación 1: hay un solo broker)
set -euo pipefail
cd "$(dirname "$0")/.." && source config.env
sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 1
sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
