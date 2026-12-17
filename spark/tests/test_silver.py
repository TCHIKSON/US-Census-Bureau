from pyspark.sql import SparkSession, functions as F
from common import nombre_col

# Test unitaire local (sans HDFS ni cluster) : normalisation Silver + moyenne ponderee.
spark = SparkSession.builder.master("local[2]").appName("test_silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# CSV brut PUMS (valeurs texte) : vide et -666666666 doivent devenir null.
brut = spark.createDataFrame(
    [("A1", "40", "50000", "52000", "20"),
     ("A2", "30", "", "-666666666", "5")],
    ["SERIALNO", "AGEP", "WAGP", "PINCP", "PWGTP"])
silver = brut.select(F.col("SERIALNO").alias("serialno"),
                     nombre_col("WAGP").alias("wage"),
                     nombre_col("PINCP").alias("income"),
                     nombre_col("PWGTP").alias("person_weight"))
rows = {r["serialno"]: r for r in silver.collect()}
assert rows["A1"]["wage"] == 50000.0
assert rows["A1"]["person_weight"] == 20.0
assert rows["A2"]["wage"] is None, "valeur vide -> null"
assert rows["A2"]["income"] is None, "-666666666 (indisponible) -> null"

# Moyenne ponderee : (60000*10 + 20000*30) / (10+30) = 30000, pas 40000 (non pondere).
p = spark.createDataFrame([(60000.0, 10.0), (20000.0, 30.0)], ["income", "person_weight"])
w = F.col("person_weight")
moy = p.agg((F.sum(F.col("income") * w) / F.sum(w)).alias("m")).first()["m"]
assert abs(moy - 30000.0) < 1e-6, moy
print("test_silver OK : normalisation vide/-666666666 -> null + moyenne ponderee validees")
spark.stop()
