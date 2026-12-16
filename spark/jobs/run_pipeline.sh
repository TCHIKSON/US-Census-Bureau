#!/usr/bin/env bash
# Pipeline batch : HDFS (CSV PUMS) -> Silver (person + housing) -> jointure -> agregats Gold.
# Un seul executeur par worker sur un poste de dev (2 coeurs par worker).
set -e
SUB="/opt/spark/bin/spark-submit --conf spark.cores.max=2 --py-files /opt/jobs/common.py"
$SUB /opt/jobs/extract_pums.py
$SUB /opt/jobs/silver_pums.py person
$SUB /opt/jobs/silver_pums.py housing
$SUB /opt/jobs/join_pums.py
$SUB /opt/jobs/aggregate_inequality.py
