#!/usr/bin/env bash
# Pipeline batch : HDFS (CSV extraits) -> Silver (person + housing) -> jointure -> agregats Gold.
# extract_sources charge aussi popest et CBP en HDFS pour la partie analytics (Lina).
set -e
SUB="/opt/spark/bin/spark-submit --conf spark.cores.max=2 --py-files /opt/jobs/common.py"
$SUB /opt/jobs/extract_sources.py
$SUB /opt/jobs/silver_pums.py person
$SUB /opt/jobs/silver_pums.py housing
$SUB /opt/jobs/join_pums.py
$SUB /opt/jobs/aggregate_inequality.py
