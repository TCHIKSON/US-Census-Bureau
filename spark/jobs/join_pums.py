from pyspark.sql import functions as F
from common import session, SILVER

# Jointure personnes x logements sur SERIALNO (meme menage) -> couche Silver pums_joined.
#
# IMPORTANT : on filtre les SERIALNO vides et on deduplique le logement a 1 ligne par
# menage AVANT de joindre. Sans ca, les cles vides ou dupliquees (lignes de pied de
# fichier, re-extractions) sont partagees par des milliers de lignes des deux cotes et
# produisent un quasi-produit cartesien : la jointure explosait a ~600 Go.
# Housing unique par menage -> jointure plusieurs-vers-un : le resultat vaut au plus le
# nombre de personnes. Jointure interne : une personne sans logement correspondant est exclue.
spark = session("join_pums")
spark.sparkContext.setLogLevel("WARN")


def serialno_valide(df):
    return df.where(F.col("serialno").isNotNull() & (F.trim(F.col("serialno")) != ""))


person = (serialno_valide(spark.read.parquet(SILVER + "/pums_person"))
          .dropDuplicates(["serialno", "sporder"]))
housing = (serialno_valide(spark.read.parquet(SILVER + "/pums_housing"))
           .dropDuplicates(["serialno"]).drop("state"))

joined = person.join(housing, "serialno")
joined.write.mode("overwrite").parquet(SILVER + "/pums_joined")

print("personnes :", person.count(), "| logements :", housing.count(),
      "| jointure :", joined.count())
spark.stop()
