#!/usr/bin/env bash
# Pipeline batch en une passe : Kafka -> Silver (person + housing) -> jointure -> agrégats Gold.
set -e
# Keep one executor per worker on developer laptops: each worker runs two cores,
# and two 1 GiB executors per worker can exhaust the local Docker/WSL memory.
SUB="/opt/spark/bin/spark-submit --conf spark.cores.max=2 --py-files /opt/jobs/common.py"
$SUB /opt/jobs/silver_stream.py person batch
$SUB /opt/jobs/silver_stream.py housing batch
$SUB /opt/jobs/join_pums.py
$SUB /opt/jobs/aggregate_inequality.py
