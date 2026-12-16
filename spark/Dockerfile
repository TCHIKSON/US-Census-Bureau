# Image commune : Spark Master, Spark Workers et exécution des jobs (PySpark).
FROM apache/spark:3.5.3-python3

USER root
ENV HADOOP_USER_NAME=hadoop
RUN python3 -m pip install --no-cache-dir numpy==1.24.4

COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY jobs/_warmup.py /opt/jobs/_warmup.py

# Télécharger le connecteur Spark <-> Kafka une fois à la construction, et le poser
# dans les jars (disponible sur le driver ET les executors, sans re-téléchargement).
RUN /opt/spark/bin/spark-submit --master "local[1]" \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      --conf spark.jars.ivy=/tmp/ivy /opt/jobs/_warmup.py \
 && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/ivy

COPY jobs /opt/jobs
COPY tests /opt/tests

USER spark
