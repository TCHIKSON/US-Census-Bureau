from pyspark.sql import SparkSession, functions as F

# Test unitaire local : la jointure personnes x logements ne doit PAS exploser.
# On reproduit la logique de join_pums.py (filtre serialno vide + dedup logement) sur un
# jeu piege : un logement duplique et des serialno vides des deux cotes provoqueraient un
# quasi-produit cartesien sans la correction.
spark = SparkSession.builder.master("local[2]").appName("test_join_cardinality").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

person = spark.createDataFrame(
    [("H1", 1), ("H1", 2), ("H1", 3), ("", 9), (None, 8)],
    ["serialno", "sporder"])
housing = spark.createDataFrame(
    [("H1", "10", 60000.0), ("H1", "10", 60000.0), ("", "99", 1.0)],  # H1 duplique + serialno vide
    ["serialno", "state", "hh_income"])


def serialno_valide(df):
    return df.where(F.col("serialno").isNotNull() & (F.trim(F.col("serialno")) != ""))


p = serialno_valide(person).dropDuplicates(["serialno", "sporder"])
h = serialno_valide(housing).dropDuplicates(["serialno"]).drop("state")
joined = p.join(h, "serialno")

# 3 personnes de H1, chacune reliee a l'unique logement H1 -> exactement 3 lignes.
assert joined.count() == 3, joined.count()
assert joined.where(F.col("serialno") == "").count() == 0, "serialno vide exclu"

# Sans correction, la meme jointure gonfle (logement duplique + clefs vides).
brut = person.join(housing, "serialno")
assert brut.count() > joined.count(), (brut.count(), joined.count())

print("test_join_cardinality OK : dedup + filtre serialno vide -> pas de fan-out")
spark.stop()
