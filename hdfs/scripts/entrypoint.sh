#!/usr/bin/env bash
set -euo pipefail
case "${1:-client}" in
  namenode)
    if [[ ! -f /hadoop/dfs/name/current/VERSION ]]; then
      if [[ -n "$(ls -A /hadoop/dfs/name)" ]]; then
        echo 'Stockage NameNode non vide mais sans VERSION : formatage automatique refusé.' >&2
        exit 1
      fi
      hdfs namenode -format -nonInteractive -clusterid census-big-data
    fi
    exec hdfs namenode
    ;;
  datanode) exec hdfs datanode ;;
  client) shift; exec "$@" ;;
  kafka-sink)
    exec java -cp "/opt/project/kafka-sink.jar:/opt/project/lib/*:$(hadoop classpath --glob)" org.census.hdfs.KafkaBronzeSink
    ;;
  raw-sync)
    exec java -Xmx256m -cp "/opt/project/kafka-sink.jar:/opt/project/lib/*:$(hadoop classpath --glob)" org.census.hdfs.RawFilesArchiver
    ;;
  *) exec "$@" ;;
esac
