#!/usr/bin/env bash
# Cree tous les topics du TP. A lancer apres "docker compose up -d".
K="docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --partitions 1 --replication-factor 1 --topic"
for t in text-input text-clean text-dead-letter weather-data station-averages clicks click-counts; do
  $K "$t"
done
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
