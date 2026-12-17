# Image commune : Spark Master, Spark Workers et exécution des jobs (PySpark).
FROM apache/spark:3.5.3-python3

USER root
ENV HADOOP_USER_NAME=hadoop
RUN python3 -m pip install --no-cache-dir numpy==1.24.4

COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

COPY jobs /opt/jobs
COPY tests /opt/tests

USER spark
