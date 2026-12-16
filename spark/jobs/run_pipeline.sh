#!/usr/bin/env bash
# Pipeline batch en une passe : Kafka -> Silver (person + housing) -> jointure -> agrégats Gold.
set -e
SUB="/opt/spark/bin/spark-submit --py-files /opt/jobs/common.py"
$SUB /opt/jobs/silver_stream.py person batch
$SUB /opt/jobs/silver_stream.py housing batch
$SUB /opt/jobs/join_pums.py
$SUB /opt/jobs/aggregate_inequality.py
