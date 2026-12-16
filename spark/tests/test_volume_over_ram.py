from pyspark.sql import functions as F
from common import session, ENVELOPE, BOOTSTRAP

# Preuve de traitement distribue : on lit TOUT le topic PUMS person en batch et on agrege.
# Lance avec des executors a la memoire reduite (voir run-tests.sh) : le dataset n'est
# jamais charge en entier en memoire, Spark traite partition par partition.
spark = session("test_volume_over_ram")
spark.sparkContext.setLogLevel("WARN")

brut = (spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "census.pums.person")
        .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())

octets = brut.selectExpr("sum(length(value)) as o").first()["o"] or 0
par_etat = (brut.select(F.from_json(F.col("value").cast("string"), ENVELOPE).alias("m"))
            .select(F.col("m.data")["STATE"].alias("state"))
            .groupBy("state").count().orderBy("state"))
lignes = par_etat.count()

print("octets lus depuis Kafka :", round(octets / 1e6, 1), "Mo")
print("etats agreges :", lignes)
print("Agregation distribuee terminee avec des executors a memoire reduite (pas d'OOM).")
spark.stop()
