from pyspark.sql import functions as F
from common import session, BRONZE_PUMS

# Preuve de traitement distribue : on lit TOUT le PUMS person depuis HDFS et on agrege.
# Lance avec des executors a memoire reduite (voir run-tests.sh) : le dataset n'est
# jamais charge en entier en memoire, Spark traite partition par partition.
spark = session("test_volume_over_ram")
spark.sparkContext.setLogLevel("WARN")

df = spark.read.option("header", True).csv(BRONZE_PUMS + "/person")
n = df.count()
par_etat = df.groupBy("STATE").count().orderBy("STATE")

print("lignes PUMS person lues depuis HDFS :", n)
par_etat.show()
print("Agregation distribuee terminee avec des executors a memoire reduite (pas d'OOM).")
spark.stop()
