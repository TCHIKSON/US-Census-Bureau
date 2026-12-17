#!/usr/bin/env bash
# Pipeline batch : HDFS (CSV extraits) -> Silver (person + housing) -> agregats Gold.
# extract_sources charge aussi popest et CBP en HDFS pour la partie analytics.
set -e
SUB="/opt/spark/bin/spark-submit --conf spark.cores.max=2 --py-files /opt/jobs/common.py"
$SUB /opt/jobs/extract_sources.py
$SUB /opt/jobs/silver_pums.py person
$SUB /opt/jobs/silver_pums.py housing
$SUB /opt/jobs/aggregate_inequality.py
# join_pums.py (jointure personnes x logements -> pums_joined) n'est PAS lance ici :
# cette table n'alimente aucun calcul Gold et ajoutait une grosse jointure + des ecritures
# HDFS inutiles. Elle reste produisible a la demande :
#   spark-submit --conf spark.cores.max=2 --py-files /opt/jobs/common.py /opt/jobs/join_pums.py
