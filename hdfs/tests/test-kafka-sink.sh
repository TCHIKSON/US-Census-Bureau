#!/usr/bin/env bash
# À exécuter dans un client Hadoop sur le réseau du Compose.
set -euo pipefail
wait-cluster.sh
topic="${TEST_TOPIC:?Fournir TEST_TOPIC après création du topic Kafka de test}"
brokers="${KAFKA_BOOTSTRAP_SERVERS:-kafka-test:9092}"
classpath="/opt/project/kafka-sink.jar:/opt/project/lib/*:$(hadoop classpath --glob)"
java -cp "$classpath" org.census.hdfs.KafkaFixtureProducer "$brokers" "$topic"
export KAFKA_BOOTSTRAP_SERVERS="$brokers" KAFKA_TOPICS="$topic" KAFKA_GROUP_ID="$topic"
export BRONZE_KAFKA_ROOT="/datalake/_tests/kafka" MAX_RECORDS=5 MAX_IDLE_SECONDS=45
java -Xmx256m -cp "$classpath" org.census.hdfs.KafkaBronzeSink
lines="$(hdfs dfs -cat "/datalake/_tests/kafka/topic=$topic/ingestion_date=*/partition=*/*.jsonl")"
[[ "$(grep -c '"offset":' <<< "$lines")" -eq 5 ]]
grep -q '"value_base64":"AAECA/8="' <<< "$lines"
grep -q '"value_base64":""' <<< "$lines"
grep -q '"value_base64":null' <<< "$lines"
grep -q '"headers":\[{"key":"source"' <<< "$lines"
[[ "$(grep -o '"offset":[0-9]*' <<< "$lines" | sort -u | wc -l)" -eq 5 ]]
echo 'PASS kafka-sink : 5 messages, binaire intact, valeur vide, tombstone et headers conservés.'
# Les offsets ayant été validés, le groupe ne doit pas relire les messages.
export MAX_RECORDS=0 MAX_IDLE_SECONDS=5
result="$(java -Xmx256m -cp "$classpath" org.census.hdfs.KafkaBronzeSink)"
grep -q 'TOTAL_RECORDS=0' <<< "$result"
echo 'PASS kafka-offsets : aucune relecture après commit.'
